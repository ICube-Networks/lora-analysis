""" inter packet time distribution extraction.

This scripts extracts from an elasticsearch instance statistics concerning
the list of devAddr, and the corresponding packets (timeseries). A different
script analyzes the distributions.

More precisely, the application first reads the data in data/dataset.parquet,
and load the associated distributions from the disk (parquet format). Then
elastic search is used to read the data for the devAddr not present in the
disk. Thus, the application may not use elastic search at all (except to
extract the list of all the devAddrs)

"""

__authors__ = ("Fabrice Theoleyre")
__contact__ = ("fabrice.theoleyre@cnrs.fr")
__copyright__ = "CNRS"
__date__ = "2025"
__version__= "1.0"





# import the config folder
import sys
sys.path.insert(1, '../config')
sys.path.insert(1, '../tools')
import glob     #to search filenames with wildcards

# elastic search for the queries
from elasticsearch import Elasticsearch

# configuration parameters
import myconfig

# my tool functions in common for the analysis
import tools

# numerical libraries
import pandas as pd
import matplotlib.pyplot as plt
import numpy as np
import math

# format
import requests, json, os, tarfile, pathlib
import matplotlib.dates as mdates
from datetime import datetime, timedelta

   
#logs
import logging
logger_preprocflow = logging.getLogger('interpkt_distribution')
logger_preprocflow.setLevel(logging.INFO)
logging.basicConfig(stream=sys.stdout)

# debug of the ES connection
#logging.getLogger('elastic_transport.transport').setLevel(logging.INFO)

# system
import signal
import time

# multiple proc
import multiprocessing as mp
import time

# parameters
DEVADDR_COUNT_MAX = 10000000        # max number of devices to support

AGG_OFFSET = 10000000               # offset for the pagination in the aggregated query
DATE_FORMAT_ELASTICSEARCH = "%Y-%m-%dT%H:%M:%S.%fZ"     # format of the date
CTRL_C_PRESSED = False              # has ctrl-c been pressed?
FILENAME_DF = myconfig.directory_data+'/dataset.parquet'# the name of the file to read/write the data frames
FILENAME_DISTRIB = myconfig.directory_data+'/distrib_'  # the prefix of the filenames for the distribution

# conditions for a new flow
DELTA_FCNT_ABS_MAX = 10000              # absolute diff: if the counter diff exceeds DELTA
DELTA_INTERPKT_ABS_TIME_MAX = 604800000  # 7 days

# multiprocess
NB_PROC_MAX = 8

# periodic save of the results (seconds)
SAVE_PERIOD_S = 900

#debuging
DEVADDR_STOP_BEFORE = ''
DEVADDR_TEST_DEBUG_DEVADDR = '' #037d345d ' #021b94c2'
DEVADDR_TEST_DEBUG_MINTIME = ''  #2024-10-18T10:07:46.000000Z' be careful about the padding with the exact nb of digits

# --------------------------------------------------------
#       ELASTIC SEARCH QUERIES
# --------------------------------------------------------


def es_query_get_devAddr():
    """ Elastic query to get the list of unique devAddrs
     
    :param clientES is an active connection to an elastic search server
    
    :returns: a list of all devAddrs
    
    :rtype: list of string
    """

    clientES = tools.elasticsearch_open_connection()

    #increase the max bucket size (may be very large)
    response = clientES.cluster.put_settings(
        body=  {
            "transient": {
                "search.max_buckets": DEVADDR_COUNT_MAX
            }
        }
    )
    #or run the following command in the console of ES
    #PUT _cluster/settings
    #{
    #   "persistent": {
    #        "search.max_buckets": 10000000
    #   }
    #}


    #Until we have still devAddr to get
    pagination_count = 0
    list_devAddr = []
    
    while True:

        try:
            response = clientES.options(
                request_timeout=3000
            ).search(
                index=myconfig.index_name,
                size=0,
                pretty=True,
                human=True,
                query=tools.queries.QUERY_DATA,
                aggs={
                    "devAddr": {
                        "terms": {
                            "field": "extra_infos.phyPayload.macPayload.fhdr.devAddr.keyword",
                            "size": DEVADDR_COUNT_MAX,
                        },
                        "aggs": {
                            "devAddr_bucket_sort": {
                                "bucket_sort": {
                                    "sort": [
                                        {"_key": {"order": "asc"}}
                                    ],
                                    "from": pagination_count * AGG_OFFSET,
                                    "size": AGG_OFFSET
                                }
                            }
                        }
                    }
                }
            )
    
        #exception in the ES query
        except Exception as e:
            print(e)
            print(e.message)
            print(e.meta)
            print(e.body)
            exit(66)
        
        
        # for the next page
        pagination_count = pagination_count + 1
        #print(pagination_count)

       # no more record
        if (len(response["aggregations"]["devAddr"]["buckets"]) == 0):
            logger_preprocflow.debug("Elastic search: last page for the aggregate query")
            break;
        
        # dump the json response for debug (VERY verbose !!)
        #logger_preprocflow.debug("GET_LIST:" + json.dumps(response.body, sort_keys=True, indent=4))
        
        # add the corresponding devAddr in the list
        for record in response["aggregations"]["devAddr"]["buckets"]:
            list_devAddr.append({"devAddr" : record["key"], "doc_count": record["doc_count"]})
  
   
    # end of extraction
    logger_preprocflow.info("\t> Found " + str(len(list_devAddr)) + " different devAddrs")
   
    #result
    devaddr_df = pd.DataFrame(list_devAddr)
    return(devaddr_df)
 
   
#create a record for this flow
def extract_flow_record(devAddr, fCnt_1st, fCnt_last, time_1st, time_last, pd_distrib):
   
    # new record to add
    if pd_distrib.size > 0:
        record = {
            'devAddr': [devAddr,],
            'fCnt_1st': fCnt_1st,
            'fCnt_last': fCnt_last,
            'time_1st': time_1st,
            'time_last': time_last,
            'mean_fCnt_diff': pd_distrib['fCnt_diff'].mean(),
            'median_fCnt_diff': pd_distrib['fCnt_diff'].median(),
            'max_fCnt_diff': pd_distrib['fCnt_diff'].max(),
            'nb_duplicates': pd_distrib['nb_duplicates'].sum(),
            'median_interpkt_time_ms': pd_distrib['interpkt_time_ms'].median(),
            'max_interpkt_time_ms': pd_distrib['interpkt_time_ms'].max(),
            'min_interpkt_time_ms': pd_distrib['interpkt_time_ms'].min(),
            'nb_pkts': [pd_distrib['interpkt_time_ms'].size,],         # number of packets = length of the list
        }
    else:
        record = {
            'devAddr': [devAddr,],
            'fCnt_1st': fCnt_1st,
            'fCnt_last': fCnt_last,
            'time_1st': time_1st,
            'time_last': time_last,
            'max_fCnt_diff': [pd.NaT,],
            'mean_fCnt_diff': [pd.NaT,],
            'median_fCnt_diff': [pd.NaT,],
            'nb_duplicates': pd_distrib['nb_duplicates'].sum(),
            'median_interpkt_time_ms': [pd.NaT,],
            'max_interpkt_time_ms': [pd.NaT,],
            'min_interpkt_time_ms': [pd.NaT,],
            'nb_pkts': [pd_distrib['interpkt_time_ms'].size,] ,        # number of packets = length of the list
       }
    
    return(record)



# one ES client per (worker) process, reused for all the queries of this process
_clientES = None

def _get_es_client():
    global _clientES
    if _clientES is None:
        _clientES = tools.elasticsearch_open_connection()
    return(_clientES)


def _worker_init():
    """ Initialization of each worker of the pool

    ctrl-c is handled by the main process only (it terminates the pool)
    """
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    _get_es_client()


def _parse_es_time(es_time):
    """ convert a time string from elastic search into a datetime """
    return(datetime.strptime(tools.time.fixMicroseconds(es_time), DATE_FORMAT_ELASTICSEARCH))



def es_query_get_devAddr_tx(devAddr, search_after=None, pit_id=None):
    """ Elastic query to get one page of packets for a given devAddr

    :param devAddr: the devADDR to ask for

    :param search_after: the sort values of the last hit of the previous page (None for the first page)

    :param pit_id: id of a point in time (None: query the index directly)

    :returns: the elastic search response (raises an exception if the query fails)

    :rtype: elastic search json response
    """

    logger_preprocflow.debug("New Elastic Search query for devAddr " + devAddr + " after " + str(search_after))

    query = tools.queries.QUERY_DATA_FOR_DEVADDR(devAddr)
    if devAddr == DEVADDR_TEST_DEBUG_DEVADDR and len(DEVADDR_TEST_DEBUG_MINTIME) > 0:
        query["bool"]["filter"].append({"range": {"time": {"gte": DEVADDR_TEST_DEBUG_MINTIME}}})

    return(_get_es_client().search(
        index = None if pit_id is not None else myconfig.index_name,     # the index is implied by the point in time
        pit = None if pit_id is None else {"id": pit_id, "keep_alive": "5m"},
        size = tools.queries.QUERY_NB_RESULT,
        query = query,
        fields=[
            "time",
            "extra_infos.phyPayload.macPayload.fhdr.fCnt",
            "_id",
            "phyPayload",
            "dup_infos.copy_of",
            "dup_infos.is_duplicate",
            "txInfo.modulation.lora.spreadingFactor"
        ],
        sort=[
            "time",
            "dup_infos.is_duplicate"        # be careful, duplicates (1) must be ranked after the original packet
        ],
        search_after=search_after,          # None -> parameter omitted (first page)
        source = False
    ))



def es_iter_pages_devAddr(devAddr):
    """ Iterate over all the packets of a devAddr, page by page (chronological order)

    Several packets may have the same sort values (time in ms, is_duplicate), typically duplicates.
    A plain search_after would skip some of them at a page boundary: when more than one page is needed,
    we use a point in time, which adds a unique tie-breaker (_shard_doc) to the sort.

    :param devAddr: the devADDR to ask for

    :returns: generator of pages (list of hits). Raises an exception if a query fails
    """

    # first page: most devAddrs have only a few packets -> one single query
    hits = es_query_get_devAddr_tx(devAddr)["hits"]["hits"]
    if len(hits) < tools.queries.QUERY_NB_RESULT:
        yield hits
        return

    # more than one page -> restart from the beginning with a point in time
    logger_preprocflow.debug("devAddr " + devAddr + ": several pages, uses a point in time")
    clientES = _get_es_client()
    pit_id = clientES.open_point_in_time(index=myconfig.index_name, keep_alive="5m")["id"]
    try:
        search_after = None
        while True:
            response = es_query_get_devAddr_tx(devAddr, search_after=search_after, pit_id=pit_id)
            pit_id = response.get("pit_id", pit_id)
            hits = response["hits"]["hits"]
            if len(hits) > 0:
                yield hits
            if len(hits) < tools.queries.QUERY_NB_RESULT:
                return
            search_after = hits[-1]["sort"]         # includes the tie-breaker
    finally:
        try:
            clientES.close_point_in_time(id=pit_id)
        except Exception as e:
            logger_preprocflow.warning("Cannot close the point in time: " + str(e))



def compute_flows_for_devAddr(devAddr):
    """ Get all the packets of a devAddr, split them into flows, and save the distribution of each flow

    :param devAddr: the devAddr to search in the DB.

    :returns: {"devAddr": devAddr, "pd_records": dataframe with one summary row per flow (None if it failed)}

    :rtype: dict
    """

    # get the list of packets for this devAddr
    # -> data packets only (with a devAddr)
    # -> ordered chronologically (by time), duplicates after their original packet

    #list of flows for this devAddr: empty (we will add a flow when we detect a new one)
    # each flow stores its distribution as a dict of columns (python lists): appending is O(1)
    flows_for_thisDevAddr = []

    # _id of an original packet -> (its flow, its row in the distribution), to count the duplicates in O(1)
    row_of_id = {}

    #for all the packets generated with this devAddr (page by page)
    try:
        for hits in es_iter_pages_devAddr(devAddr):

            # identification of the flows for all the packets
            for current_packet_data in hits:
                fields = current_packet_data["fields"]

                # If duplicate, search the flow of the original packet
                # the original packet has already been processed since duplicates are packets received *later*
                if fields["dup_infos.is_duplicate"][0] is True:
                    location = row_of_id.get(fields["dup_infos.copy_of"][0])

                    # bug: no original packet found -> discard this duplicated packet
                    if location is None:
                        logger_preprocflow.error("No packet matches this duplicate " + fields["_id"][0] + " copy of " + fields["dup_infos.copy_of"][0])
                    else:
                        flow, row = location
                        flow['distrib']['nb_duplicates'][row] += 1
                    continue

                # -- The rest of this loop corresponds to a non duplicated packet --

                #info on the packet to handle
                time_current = current_packet_data["sort"][0]       # epoch time in ms
                fCnt_current = fields["extra_infos.phyPayload.macPayload.fhdr.fCnt"][0]
                time_current_dt = _parse_es_time(fields["time"][0])
                found = False

                #search for an active flow to which the current packet may correspond
                for flow in flows_for_thisDevAddr:
                    time_difference_ms = time_current - flow['epochtime_last']
                    fCnt_difference = fCnt_current - flow['fCnt_last']

                    # is it same flow ?
                    # 1st condition: the difference for the sequence number does not exceed a given DELTA value
                    # 2nd condition: the time between two packets does not exceed the max inter packet time X the max nb of missed packets
                    # 3rd condition: the time difference between two packets does not exceed MAX (= one week)
                    if (1 <= fCnt_difference < DELTA_FCNT_ABS_MAX) \
                    and ((flow['max_interpkt_time_ms'] == 0) or (flow['max_interpkt_time_ms'] * 2 >= time_difference_ms / fCnt_difference))\
                    and (0 < time_difference_ms < DELTA_INTERPKT_ABS_TIME_MAX) :

                        # ok, this packet corresponds to the flow
                        found = True

                        # normalize the interpacket time by the number of frames I've missed (fnct_diff)
                        interpkt_time_ms = time_difference_ms / fCnt_difference

                        # update info of this flow
                        flow['epochtime_last'] = time_current
                        flow['time_last'] = time_current_dt
                        flow['fCnt_last'] = fCnt_current
                        flow['max_interpkt_time_ms'] = max(flow['max_interpkt_time_ms'], interpkt_time_ms)

                        # append a record at the end of the distrib
                        distrib = flow['distrib']
                        row_of_id[fields["_id"][0]] = (flow, len(distrib['_id']))
                        distrib['interpkt_time_ms'].append(interpkt_time_ms)
                        distrib['fCnt_diff'].append(fCnt_difference)
                        distrib['fCnt'].append(fCnt_current)
                        distrib['SF'].append(fields["txInfo.modulation.lora.spreadingFactor"][0])
                        distrib['time'].append(time_current_dt)
                        distrib['phyPayload'].append(fields["phyPayload"][0])
                        distrib['_id'].append(fields["_id"][0])
                        distrib['nb_duplicates'].append(0)          # not a duplicate

                        break  # exit loop since packet corresponds to the flow, no need to further iterate.

                #no flow exists -> create a new one for this devAddr
                if found is False:
                    flow = {
                        'fCnt_1st': fCnt_current,
                        'fCnt_last': fCnt_current,
                        'time_1st': time_current_dt,
                        'time_last': time_current_dt,
                        'epochtime_last': time_current,
                        'max_interpkt_time_ms': 0,
                        'distrib': {
                            'interpkt_time_ms' : [0],
                            'fCnt_diff' : [0],
                            'fCnt' : [fCnt_current],
                            'SF' : [fields["txInfo.modulation.lora.spreadingFactor"][0]],
                            'time' : [time_current_dt],
                            'phyPayload' : [fields["phyPayload"][0]],
                            '_id' : [fields["_id"][0]],        #new flow, so cannot be a duplicated packet
                            'nb_duplicates' : [0]              #same reason
                        }
                    }
                    flows_for_thisDevAddr.append(flow)
                    row_of_id[fields["_id"][0]] = (flow, 0)

    except Exception as e :
        logger_preprocflow.critical("Error (Elastic search query or parsing of the response) for devAddr " + devAddr + " -> " + repr(e))
        return({"devAddr": devAddr, "pd_records": None})

    if len(flows_for_thisDevAddr) == 0:
        logger_preprocflow.error("No flow for the devAddr " + str(devAddr))
        return({"devAddr": devAddr, "pd_records": None})

    #all flows must be saved (or more precisely, their distribution)
    records_summary = []
    for flow in flows_for_thisDevAddr:
        pd_distrib = pd.DataFrame(data=flow['distrib'])

        #save the raw distribution (dataframe in a file)
        save_distrib_to_disk(pd_distrib=pd_distrib, devAddr=devAddr, time_1st=flow['time_1st'])

        #extract the summarized record only
        records_summary.append(pd.DataFrame(data=extract_flow_record(devAddr=devAddr, fCnt_1st=flow['fCnt_1st'], fCnt_last=flow['fCnt_last'],  time_1st=flow['time_1st'], time_last=flow['time_last'], pd_distrib=pd_distrib)))

    return({"devAddr": devAddr, "pd_records": pd.concat(records_summary, ignore_index=True)})



       
      
# --------------------------------------------------------
#       DISK PERSISTENT STORAGE
# --------------------------------------------------------


  
  
  
def load_from_disk(verbose=False):
    """ Load from disk the dataframe (with parquet)
        
    :return pd_all_flows: the pandas dataframe

    
    """
 
    if verbose:
        logger_preprocflow.info("Loading parquet data from " + FILENAME_DF + " :")
        logger_preprocflow.info("\t> Reading values ....")

    if  os.path.exists(FILENAME_DF):
        pd_all_flows = pd.read_parquet(FILENAME_DF)
        
        # force some types in the pandaframe
        pd_all_flows['nb_pkts'] = pd_all_flows['nb_pkts'].astype('int')
    else:
        logger_preprocflow.info(FILENAME_DF + " doesn't exist.")
        pd_all_flows = pd.DataFrame({'empty' : []})


    return(pd_all_flows)
    

#save to the disk the main dataframe regrouping all the flow stats (individual distributions per flow are handled separately)
def save_to_disk(pd_all_flows):
    """ Save to disk the dataframe (with parquet)
        
    :param pd_all_flows: the pandas dataframe
    X columns:
    devAddr: string
    median_interpkt_time_ms: float (seconds)
    nb_pkt: integer
    etc.
    """

    
    # savings separately the dataframe without the individual distributions p(arquet format)
    #pd_all_flows[['devAddr', 'nb_pkts', 'median_interpkt_time_ms']].to_parquet(FILENAME_DF)
    pd_all_flows.to_parquet(FILENAME_DF)
   
      
 


def load_distribs_forDevAddr_from_disk(pd_all_flows, devAddr, verbose=False):
    """ load a list of individual distribution from the disk into a dataframe (with parquet)
        
    :param pd_all_flows: a pandas distribution representing all the flows (synthetic data) in the dataset

    :param devAddr: the devAddr to read from the filesystem
    
    :param verbose: verbose mode (default=False) to debug
     
    :returns: the updated pd_distrib (a list of dataframes with the raw distribution  -- inter packet time + fCnt + etc.)
    
    :rtype: a list of dataframe (be careful, several flows may be included, since several flows can be associated to the same devAddr)
    
    """
     
    #get all the time for this devAddr
    for time_1st in pd_all_flows[pd_all_flows['devAddr'] == devAddr]['time_1st']:
    
        filename_distrib = FILENAME_DISTRIB + devAddr + '_' + time_1st.strftime(tools.time.DATE_FORMAT_FILENAME) + '.parquet'
        pd_read = pd.read_parquet(filename_distrib)
        
        if verbose:
           logger_preprocflow.info("Addr=" + devAddr + " Distrib_length=" + str(pd_read['interpkt_time_ms'].size) + " filename=" + filename)
 
    
    return(pd_read)
    
    
def load_distribs_forDevAddr_and_time_1st_from_disk(devAddr, time_1st, verbose=False):
    """ load one distribution from the disk into a dataframe (with parquet)
        
    :param devAddr: the devAddr to read
    
    :param time_1st: the time (of the first packet of the flow) to read

    :returns: the raw distribution (inter packet time + fCnt + etc.)
    
    :rtype: dataframe
    
    """
     
    filename_distrib = FILENAME_DISTRIB + devAddr + '_' + time_1st.strftime(tools.time.DATE_FORMAT_FILENAME) + '.parquet'
    pd_distrib = pd.read_parquet(filename_distrib)
    if verbose:
        logger_preprocflow.debug("Addr=" + devAddr + " Distrib_length=" + str(pd_distrib['interpkt_time_ms'].size) + " filename=" + filename_distrib)
    
     
    return(pd_distrib)



     
def save_distrib_to_disk(pd_distrib, devAddr, time_1st):
    """ Save to disk a dataframe (with parquet)
        
    :param pd_distrib: the pandas dataframe to store
    
    : param devAddr: string, the devAddr of ths flow
    
    : param time_1st: integer, the mqtt time of the first packet of the flow
    """
     
    # store the timeseries in individual files
    filename_distrib = FILENAME_DISTRIB + devAddr + '_' + time_1st.strftime(tools.time.DATE_FORMAT_FILENAME) + '.parquet'
    logger_preprocflow.debug("Addr=" + devAddr + " Distrib_length=" + str(pd_distrib['interpkt_time_ms'].size) + " filename=" + filename_distrib)
    pd_distrib.to_parquet(filename_distrib)
 
 
  

  
  
  
  
  
# --------------------------------------------------------
#       APPLICATION (INTERRUPTABLE)
# --------------------------------------------------------

 
class Application:
    """ Class to define the application to run (for the analysis)
    We can stop the application with a ctrl-c  since the number of flows is very high
    
    """

    def __init__( self, pd_all_flows ):
        """ Creation of the app object

        """
        #properties
        self.pd_all_flows = pd_all_flows
        self.pending_records = []        # results not yet concatenated into pd_all_flows (one single concat is much faster)


    def flush_results(self):
        """ Concatenate the pending results into pd_all_flows """
        frames = [df for df in [self.pd_all_flows] + self.pending_records if not df.empty]
        if len(frames) > 0:
            self.pd_all_flows = pd.concat(frames, ignore_index=True)
        self.pending_records = []


    def save(self):
        """ Save to the disk all the results obtained so far """
        self.flush_results()
        save_to_disk(self.pd_all_flows)
        logger_preprocflow.info("> " + str(len(self.pd_all_flows)) + " flows saved to " + FILENAME_DF)


    # store one result (one devAddr)
    def put_result_in_dataframe(self, result):
        pd_records = result['pd_records']
        devAddr = result['devAddr']

        if pd_records is not None :
            self.pending_records.append(pd_records)

            #logs
            logger_preprocflow.info("\t" + devAddr + "\t" + str(pd_records.shape[0]) + "\t\t" + str(pd_records["nb_pkts"].sum())  )
        else:
            logger_preprocflow.info("\t" + devAddr + " is faulty (pd_records is None) \t0" )
            # NB: this record has failed, but the corresponding devAddr will not be registered
            # as processed. Will be considered during the next execution

    def MainLoop( self ):
        """ Ask for all the packets for each devAddr to store info in a pandas dataframe
                    
        """

        #if the string is not empty, DEBUG mode to collect info on ONE devaddr
        if len(DEVADDR_TEST_DEBUG_DEVADDR) > 0 :
            devAddr_list = [DEVADDR_TEST_DEBUG_DEVADDR]
            logger_preprocflow.info("DEBUG for devaddr " + DEVADDR_TEST_DEBUG_DEVADDR)
        #get the list of devaddrs in the elastic search DB
        else :
            devAddr_pending_df = es_query_get_devAddr()
            # the largest devAddrs first: avoids a long tail with one worker processing a huge devAddr alone at the end
            devAddr_list = devAddr_pending_df.sort_values('doc_count', ascending=False, kind='stable')['devAddr']


        # empty pandas dataframe (none read from the disk) -> let's create it
        # or if DEBUG mode for one devAddr
        if self.pd_all_flows.empty is True or len(DEVADDR_TEST_DEBUG_DEVADDR) > 0  :
            self.pd_all_flows = pd.DataFrame({'devAddr': [], 'fCnt_1st': [], 'fCnt_last': [], 'time_1st': [], 'time_last': [], 'median_interpkt_time_ms': [], 'max_interpkt_time_ms': [], 'min_interpkt_time_ms': [], 'nb_pkts': []})

        # Else, some have already been extracted from the disk
        # remove from the pending list the devAddr already handled
        # NB: a devAddr may correspond to multiple flows. But when a devAddr is processed, all the corresponding flows are also processed
        else:
            devAddr_proc = self.pd_all_flows['devAddr'].drop_duplicates()
          
            logger_preprocflow.info(str(len(devAddr_proc)) + " devAddr already processed and saved in local:")
           
            #for debuging
            if (logger_preprocflow.getEffectiveLevel() <= logging.DEBUG):
                logger_preprocflow.debug("\tdevAddr\t\tNb flows\tNb pkts")
            
                for devAddr in devAddr_proc:
                    #remove the corresponding row
                    #devAddr_pending_df = devAddr_pending_df[devAddr_pending_df['devAddr'].ne(devAddr)]
                
                    pd_records = load_distribs_forDevAddr_from_disk(self.pd_all_flows, devAddr, verbose=False)
                      
                    logger_preprocflow.debug("\t" + devAddr + "\t" + str(len(pd_records)) + "\t\t" + str(self.pd_all_flows[self.pd_all_flows.devAddr == devAddr]["nb_pkts"].sum()) )
                    logger_preprocflow.debug("memory: "+ str(sys.getsizeof(self.pd_all_flows) / (1024 * 1024)) + " MB")
            
 
            #drop the devAddr already processed from the dataframe
            #index_drops = devAddr_pending_df['devAddr'].isin(devAddr_proc).index
            logger_preprocflow.info("\t> " + str(len(devAddr_proc)) + " to drop")
            #devAddr_pending_df.drop(index_drops, inplace = True)
            devAddr_list = devAddr_list[devAddr_list.isin(devAddr_proc) == False]
            logger_preprocflow.info("\t> ... dropped")
    
    
       
        #get the inter packet times for a given devAddr
        logger_preprocflow.info("> Reading new values in Elastic Search ( "+ str(len(devAddr_list)) +" )")
        logger_preprocflow.info("\tdevAddr\t\tNb flows\tNb pkts")
    
    
        devAddr_list = list(devAddr_list)

        # debug to stop before this devAddr
        if DEVADDR_STOP_BEFORE in devAddr_list:
            logger_preprocflow.info("------- Stop before " + DEVADDR_STOP_BEFORE  + "  ----- ")
            devAddr_list = devAddr_list[:devAddr_list.index(DEVADDR_STOP_BEFORE)]

        # debug mode: one devAddr, in this process
        if len(DEVADDR_TEST_DEBUG_DEVADDR) > 0:
            self.put_result_in_dataframe(compute_flows_for_devAddr(DEVADDR_TEST_DEBUG_DEVADDR))
            print("------- Application interrupted -- DEVADDR_TEST_DEBUG  ----- ")
            return

        # a pool of workers processes the devAddrs, results are handled as soon as they are available
        # ctrl-c: the pool is terminated, and the results obtained so far are saved (by the caller)
        pool = mp.Pool(NB_PROC_MAX, initializer=_worker_init)
        last_save = time.monotonic()
        try:
            for result in pool.imap_unordered(compute_flows_for_devAddr, devAddr_list):
                self.put_result_in_dataframe(result)

                # periodic save, to not lose everything in case of crash
                if time.monotonic() - last_save > SAVE_PERIOD_S:
                    self.save()
                    last_save = time.monotonic()

            pool.close()
        except KeyboardInterrupt:
            logger_preprocflow.info("------- Application interrupted (ctrl-c) -- saving the results ----- ")
            pool.terminate()
        pool.join()


      
      
      
      
      
# --------------------------------------------------------
#       MAIN
# --------------------------------------------------------

    
# executable
if __name__ == "__main__":
    """Executes the script to extract the distribution of inter packet times from elastic search
 
    """
    
    
    # ---- disk -----
    # load data that is on the disk (already read previously)
    pd_all_flows = load_from_disk(verbose=True)
    

    # -- elastic search ----
    # extract from elastic search what was not read on the disk
    # encapsulated in a class to be able to stop the computation with a ctrl-c
    app = Application(pd_all_flows)
    app.MainLoop()

    # ---- disk -----
    # save the pandas frame to the disk (not in debug mode: it contains only one devAddr)
    if len(DEVADDR_TEST_DEBUG_DEVADDR) == 0:
        app.save()


     
    
    
