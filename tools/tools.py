""" Tools for elastic search manipulations.

This module loads a few specific tools to help for elastic search queries.

"""

__authors__ = ("Fabrice Theoleyre")
__contact__ = ("fabrice.theoleyre@cnrs.fr")
__copyright__ = "CNRS"
__date__ = "2023"
__version__= "1.0"


# import the config folder
import sys
sys.path.insert(1, '../config')
sys.path.insert(1, '../tools')

# configuration parameters
import myconfig

# local libraries for the analysis
import lorawan_dissector

# json
import json
import flask 

# numerical libraries
import pandas as pd
from matplotlib.dates import MO, TU, WE, TH, FR, SA, SU
from math import *


# elastic search for the queries
from elasticsearch import Elasticsearch
from elasticsearch.helpers import streaming_bulk
from elasticsearch.helpers import parallel_bulk


#logs
import logging
logger_tool = logging.getLogger('tools')
logging.basicConfig(stream=sys.stdout, level=logging.WARNING)
logging.getLogger('elastic_transport.transport').setLevel(logging.WARNING)




            
############################################################
#           ES -> dataframe   (two dimensions array)
############################################################


# walk recursively in an aggregated reply
def elasticsearch_walk_aggrep(es_reply, agg_names, depth, results_df, tuple, field_values, key_as_string):
    """Walk in an aggregate elastic search response.
    
    This function parses a json elastic search response from an aggregate query to store everything in a dataframe. It is a recursive implementation of elasticsearch_agg_into_dataframe(). So, there is probaby no need no call it directly.
    
    :param string es_reply: a json reply from the elastic search server.
    
    :param list of strings agg_names: list of field names to parse the elastic search query.
    
    :param depth: the depth where we are from the ground zero (recursive function)
    
    :param results_df: pandas dataFrame to enrich with a novel record.
    
    :param tuple: the partial tuple to insert in the dataFrame. Will be inserted only when it is complete (max depth -- last level in the elastic response).
    
    :param field_values: list of field values to retrieve when we reach the maximum depth (last level in the elastic response).
    
    :param  key_as_string: force the key to be considered a string (useful to retrieve a key which is a date, and which should not be interpreted).
    
    :returns: pandas dataFrame containing the histogram
    :rtype: DataFrame
    """


    if key_as_string:
        key = "key_as_string"
    else:
        key = "key"
    
    
  
    
    #last recursive call, save the value (doc_count) in the tuple, and push the tuple into the dataframe
    if(depth == len(agg_names)):
        logger_tool.debug("--last depth----")
        logger_tool.debug(es_reply)
        tuple['count'] = [es_reply['doc_count']]
        
        # the parameter is not an empty string: store as well the corresponding value
        for field_value in field_values:
            
            logger_tool.debug("Field: ", field_value)

        
            tuple[field_value] = [es_reply[field_value]['value']]
            if 'value_as_string' in es_reply[field_value]:
                tuple[field_value+'as_string'] = [es_reply[field_value]['value_as_string']]
        
        
        
        results_df = pd.concat([results_df, pd.DataFrame.from_dict(tuple)], ignore_index=True)
        return(results_df)

    #debug
    logger_tool.debug("-----------------")
    logger_tool.debug("depth:" + str(depth))
    logger_tool.debug(" agg_names=" + agg_names[depth])
    logger_tool.debug(es_reply)
    logger_tool.debug("-----------------")

    #keep on walking recursively in the aggregated reply
    for elem in es_reply[agg_names[depth]]["buckets"]:
        logger_tool.debug("----- elem -------")
        logger_tool.debug(elem)
    
        # store the corresponding value for this tuple
        tuple[agg_names[depth]] = [elem['key']]
        results_df = elasticsearch_walk_aggrep(es_reply=elem, agg_names=agg_names, depth=depth+1, results_df=results_df, tuple=tuple, field_values=field_values, key_as_string=key_as_string)
        
    return(results_df)
   


# transform an elastic search reply to an agg query into a pandas dataframe
def elasticsearch_agg_into_dataframe(es_reply, agg_names, field_values="", key_as_string=True):
    """Transofrm an aggregate elastic search response into a pandas dataFrame.
    
    This function parses a json elastic search response from an aggregate query to store everything in a dataframe. The function expects a json reply with a list of aggregate name (for which a bucket field exists) to finally extract the final count number of elastic search. Then, all the values of the fields are stored with the count number in the pandas dataFrame.
    
    :param string es_reply: a json reply from the elastic search server.
    
    :param list of strings agg_names: list of field names to parse the elastic search query.
        
    :param field_values: list of field values to retrieve when we reach the maximum depth (last level in the elastic response).
    
    :param  key_as_string: force the key to be considered a string (useful to retrieve a key which is a date, and which should not be interpreted).
    
    :returns: pandas dataFrame containing the histogram
    :rtype: DataFrame
    """
        
    logger_tool.debug("Start analysis")
    
       
    #panda dataframe
    results_df = pd.DataFrame()
    tuple = {}
    
    #walk in the response of elastic search with the aggregated fields
    results_df = elasticsearch_walk_aggrep(es_reply=es_reply["aggregations"], agg_names=agg_names, depth=0, results_df=results_df, tuple=tuple, field_values=field_values, key_as_string=key_as_string)
    
    logger_tool.debug("Start analysis")
    logger_tool.debug(results_df)
        
    return(results_df)






############################################################
#           GENERIC QUERIES
############################################################


def elasticsearch_query_count_docs_with_twofields(fieldnames):
    """ Elastic search query for a double aggregate query.
    
    This function sends a query to an elastic search server to retrive the doc counts for two field values (fieldname1 and fieldname2), and returns the corresponding pandas DataFrame    
    
    :param dictionary params: a list of two field names (with the keys fieldname1 and fieldname2) to construct the elastic search query
    
    :returns: a pandas DataFrame which contains the count numbers for each fields in the params variable (hierarchical aggregate)
    :rtype: DataFrame
    """

    clientES = elasticsearch_open_connection()

    #get the number of valid records per day of the week
    resp = clientES.options(
        basic_auth=(myconfig.user, myconfig.password)
    ).search(
        index=myconfig.index_name,
        size=0,
        pretty=True,
        human=True,
        query=queries.QUERY_EXTRAINFO_EXIST_NODUP,
        aggs={
            fieldnames['fieldname1']:{
                "terms": {
                    "field": fieldnames['fieldname1'],
                    "size": 1000
                },
                "aggs":{
                    fieldnames['fieldname2']:{
                        "terms" :{
                            "field" : fieldnames['fieldname2'],
                            "size": 1000
                        }
                    }
                }
            }
        }
    )
       
    # transform the aggregation results into a pandas' dataframe
    results_df = elasticsearch_agg_into_dataframe(es_reply=resp, agg_names=(fieldnames['fieldname1'], fieldnames['fieldname2']), key_as_string=False)
    
    # close the elastic connection
    clientES.transport.close()
    
    if results_df.empty:
        print("Empty pandaframe")
        exit(2)
    
    #result
    return(results_df)
 
 




############################################################
#           TIME
############################################################


class time:

    DATE_FORMAT_ELASTICSEARCH = "%Y-%m-%dT%H:%M:%S.%fZ"     # format of the date in the elastic search dataset (mqtt time)
    DATE_FORMAT_FILENAME = "%Y-%m-%d_%H.%M.%S.%f"     # format of the date for filenames


    def fixMicroseconds(timestamp):
        """
        Padd the microseconds field with zeros
        
        Format (the microsecond field may be absent): 
        2020-10-05T19:08:35Z
        2020-10-05T19:08:35.262Z
        2020-10-05T19:08:35.251262Z
        
        """
        parts = timestamp.split('.')
        # usual case: 2020-10-05T19:08:35.251262Z
        if len(parts) == 2:
            last_parts = parts[-1].split('Z')
            
            #specifc case: more than 6 digits (nanosec) -> divides by 10 until I have 6 digits only
            while (int(last_parts[0]) > 999999 ):
                last_parts[0] = format(floor(int(last_parts[0]) / 10))
            
 
        #no microsecond: 2021-02-01T02:11:40Z
        else:
            parts = timestamp.split('Z')
            last_parts = ["0"]

    

        # replace the last elemen with padded zeros, and append the 'Z'
        return '.'.join(
            parts[:-1] + ['{:06d}'.format(int(last_parts[0]))]
        )+'Z'
   
   


############################################################
#           Generic Queries (body of ES)
############################################################


class queries:
    """
    Class that regroups common elastic search queries.
     
    """
    
    # parameters
    QUERY_NB_RESULT = 10000             # max number of results for one query
    CLUSTER_BUCKET_SIZE = 20000000      # max size of the bucket for agg queries (NB: all the existing devAddr possibly)
    DATE_START_DATASET = "2020-09-01"   # the date of the first correct packet in the dataset


    
    # fields extra_info exist for the frame
    QUERY_EXTRAINFO_EXIST =  {
            "bool": {
              "filter": [
                    {"exists": { "field": "extra_infos" }},
                    {"match": {"rxInfo.modulation": "LORA"}},
                ]
            }
        }
    """
    Query to match all the documents that have an extra_infos field.
    """
    
    # fields extra_info exist for the frame
    QUERY_EXTRAINFO_EXIST_NODUP =  {
            "bool": {
              "filter" : [
                    {"match": {"dup_infos.is_duplicate": False}},
                    {"exists": {"field": "extra_infos" }},
                    {"match": {"txInfo.modulation.type": "LORA"}},
              ]
              #,
              #"must" : [{
              #  "range": {
              #      "time": {
              #            "gte": "2025-07-10T09:40:19.485088Z",
              #      }
              #  }
              #}]
            }
        }
    """
    Query to match all the documents that have an extra_infos field, are data packets and are not duplicates.
    """

    # fields extra_info exist for the frame
    QUERY_NOEXTRAINFO_EXIST =  {
            "bool": {
                "must_not": [
                    {"term" :{ "extra_infos.version": lorawan_dissector.EXTRA_INFO_VERSION }},
                ],
                "must": [
                    {"match": {"txInfo.modulation.type": "LORA"}},
                ]
            }
        }
    
    
    """
    Query to match all the documents that have NO extra_infos field.
    """
    
    # no data frames
    QUERY_NODATA =  {
            "bool": {
              "must_not": [
                    { "term": { "extra_infos.phyPayload.mhdr.mType": "2" }  }
                ],
                "must": [
                    {"match": {"txInfo.modulation.type": "LORA"}},
                ]

            }
        }
    """
    Query to match all the documents that are data packets (extra_infos mtype=2).
    """

    # the data frames only
    QUERY_DATA =  {
            "bool": {
              "must": [
                    { "term": {"extra_infos.phyPayload.mhdr.mType": "2"}    },
                    {"match": {"txInfo.modulation.type": "LORA"}},
                    {
                        "range":{
                            "time":{
                                 "gte": DATE_START_DATASET,
                                 #"lte": "2020-12-30",
                                 "format": "year_month_day",
                            }
                        }
                    },
                    {"exists": {"field": "dup_infos.is_duplicate" } },
                ]
            }
        }
    """
    Query to match all the documents that are data packets and with a channel info.
    """

    # the data frames only
    QUERY_DATA_WITH_CHANNEL =  {
            "bool": {
              "must": [
                    { "term": {"extra_infos.phyPayload.mhdr.mType": "2"}    },
                    { "match": {"txInfo.modulation.type": "LORA"}},
                    {
                        "range":{
                            "time":{
                                 "gte": DATE_START_DATASET,
                                 #"lte": "2020-12-30",
                                 "format": "year_month_day",
                            }
                        }
                    },
                    {"exists": {"field": "dup_infos.is_duplicate" } },
                    {"exists": {"field": "rxInfo.channel" } },
                    {"exists": {"field": "rxInfo.snr" } },
                    {"exists": {"field": "rxInfo.rssi" } },
                    {"exists": {"field": "rxInfo.crcStatus" } },
                    {"exists": {"field": "txInfo.modulation.lora.spreadingFactor" } },
                ]
            }
        }
    
    """
    Query to match all the data packets for a specific devADDr
    """
    
    def QUERY_DATA_FOR_DEVADDR (devAddr) :
        return(
        {
            "bool": {
              "filter" : [
                    {"term": {"extra_infos.phyPayload.mhdr.mType": "2"}},
                    #{"match": {"txInfo.modulation.type": "LORA"}},
                    # exact match on the keyword field (faster than an analyzed match query)
                    {"term":  {"extra_infos.phyPayload.macPayload.fhdr.devAddr.keyword": devAddr }},
                    # filter context: no scoring needed
                    {"exists": {"field": "dup_infos.is_duplicate" } },
              ],
            }
        }
        )
    
    """
    Query to match all the documents that are data packets (extra_infos mtype=2), removing duplicates.
    """

    QUERY_ALL = {
            "bool": {
                "filter": [
                    {"match": {"txInfo.modulation.type": "LORA"}},
                    {"match": {"rxInfo.crcStatus": "CRC_OK"}},
                    {
                        "range":{
                            "time":{
                                 "gte": DATE_START_DATASET,
                                 #"lte": "2020-12-30",
                                 "format": "year_month_day",
                            }
                        }
                    }
                ]
            }
        }
        
        
    """
    Query to match any document corresponding to a correctly received LoRa frame, removing duplicated packets.
    """
    
    QUERY_ALL_NODUP = {
            "bool": {
                "filter": [
                    {"match": {"txInfo.modulation.type": "LORA"}},
                    {"match": {"rxInfo.crcStatus": "CRC_OK"}},
                    {"match": {"dup_infos.is_duplicate": False}},
                    {
                        "range":{
                            "time":{
                                 "gte": DATE_START_DATASET,
                                 "format": "year_month_day",
                            }
                        }
                    }
                ]
            }
        }






############################################################
#           ELASTIC SEARCH
############################################################


def elasticsearch_open_connection():

    """
    Open a connection to the elastic search server
    
    """
    
    #elastic connection
    DEBUG_ES = False
    clientES = Elasticsearch(
        "https://"+myconfig.hostname+":9200",
        ssl_assert_fingerprint=(myconfig.cert_fingerprint), #certificate of the server (its fingerprint)
        basic_auth=(myconfig.user, myconfig.password),      #credentials
        request_timeout=3000,                              #10s for the requests
    )
    logger_tool.debug(clientES.info())
    
    return(clientES)



def elasticsearch_create_pit(clientES):
    """
    Create a PIT for an existing elastic search connection
    
    """
    
    result = clientES.open_point_in_time(
        index=myconfig.index_name,
        keep_alive="10m"
    )

    return(result['id'])



def elasticsearch_push_updates(bulk_update):
    """
    Pushes a list of updates to the elastic search server
 
    """
    
    clientES = elasticsearch_open_connection()
   

    logger_tool.debug(json.dumps(bulk_update, sort_keys=True, indent=4))

   
    #for okay, result in streaming_bulk(client=clientES_bulk, actions=bulk_update):
    for okay, result in parallel_bulk(client=clientES, actions=bulk_update, chunk_size=5000, thread_count=4):
        action, result = result.popitem()
        
        logger_tool.debug("action: ", action)
        logger_tool.debug("result: ", result)

        if not okay:
            logger_tool.error("Update failed: ", result["_id"])

    clientES.transport.close()




############################################################
#           Day of the week (string) -> int
############################################################



class dayofweek:
    """
    Class that regroups names of the days of week (starting with monday).
     
    """
    short = ('Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun')
    """
    shortnames for the days of the week (starting with monday)
    """
    
    long = ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')
    """
    long names for the days of the week (starting with monday)
    """


# return the string associated to a weekday id (int)
def shortdayofweek_to_int(day):
    """Transform a short day of week into an in int.
    
    A day of week (short string with 3 letters) is converted in a number (monday = 0)
    
    :param string day: day of week with 3 letters.
    
    :returns: the integer corresponding to this day
    :rtype: int
    """

    for i in range(0, len(dayofweek.short)):
        if dayofweek.short[i] == day:
            return(i)
      
    raise Exception('Unknown week of day')

# return the int associated to a weekday (string)
def int_to_shortdayofweek(day):
    """Transform a int into a short day of week.
    
    A number (monday = 0) is converted into a short day of week (short string with 3 letters)
    
    :param int day: integer (0..6).
    
    :returns: the corresponding day of the week (3 letters only)
    :rtype: string
    """
    
    if (day <0 or day>7):
        raise Exception('Unknown week of day')
    return(dayofweek.short[i])
        
# return the string associated to a weekday id (int)
def longdayofweek_to_int(day):
    """Transform a long day of week into an in int.
    
    A day of week (complete name) is converted in a number (monday = 0)
    
    :param string day: day of week with its long name
    
    :returns: the integer corresponding to this day
    :rtype: int
    """
    
    for i in range(0, len(dayofweek.long)):
        if dayofweek.long[i] == day:
            return(i)
      
    raise Exception('Unknown week of day')

# return the int associated to a weekday (string)
def int_to_longdayofweek(day):
    """Transform a int into a short day of week.
    
    A number (monday = 0) is converted into a long day of week (full name)
    
    :param int day: integer (0..6).
    
    :returns: the corresponding day of the week (long name)
    :rtype: string
    """
    
    if (day <0 or day>7):
        raise Exception('Unknown week of day')
    return(dayofweek.long[i])
     
     
     
