#!/usr/bin/env python3

""" Enrich the dataset with extrainfos fields .

This scripts parses the dataset to identify records (aka docs) that do not have extrainfo fields
(or an outdated version) to update them. More precisely, it decodes the LoRaWAN frames to construct the extra_info.

One single pass over the documents to update:
- the index is read through a point in time (consistent snapshot: the updated documents are not read again,
  no refresh needed), split in NB_PROC slices processed in parallel (one process per slice)
- each process decodes its frames, and pushes partial updates (only the extra_infos field is sent)

Usage: python3 insert_extra_infos.py [--index INDEX] [--all] [--dry-run]
"""

__authors__ = ("Fabrice Theoleyre")
__contact__ = ("fabrice.theoleyre@cnrs.fr")
__copyright__ = "CNRS"
__date__ = "2023"
__version__= "2.0"




# import the config folder
import sys
sys.path.insert(1, '../config')
sys.path.insert(1, '../tools')

# elastic search for the queries
from elasticsearch.helpers import streaming_bulk
# configuration parameters
import myconfig

# dissector and tools for LoRaWAN frames
import lorawan_dissector

# my tool functions in common for the analysis
import tools

# sys
import argparse, collections, signal, time
import multiprocessing as mp

#logs
import logging
LOGGER = logging.getLogger('dataset_decodeFrames')
logging.basicConfig(stream=sys.stdout, level=logging.INFO)
logging.getLogger('elastic_transport.transport').setLevel(logging.WARNING)



# parameters
NB_PROC = 8                     # number of slices (= processes) read in parallel
BULK_CHUNK_SIZE = 2000          # number of updates per bulk request
PIT_KEEP_ALIVE = "10m"          # the point in time must survive between two pages
LOG_PERIOD_S = 60               # progress logs
REQUEST_TIMEOUT_S = 120         # a request without answer is sent again (default of tools: 3000 s, the script may hang
MAX_RETRIES = 5                 # on a dead connection). The updates are idempotent: a retry is safe

# replace the whole extra_infos object (a partial "doc" update would merge it with the previous version:
# obsolete sub fields would be kept)
SCRIPT_SET_EXTRA_INFOS = "ctx._source.extra_infos = params.extra_infos"




############################################################
#   ONE SLICE OF THE DOCUMENTS
############################################################


def _worker_init():
    """ ctrl-c is handled by the main process only (it terminates the pool) """
    signal.signal(signal.SIGINT, signal.SIG_IGN)


def process_slice(task):
    """ Decode the frames of one slice of the documents, and push the updates

    :param task: (index, pit_id, slice_id, nb_slices, query, dry_run)

    :returns: counters (decoded, updated, failed, identical/different in dry-run mode)

    :rtype: Counter
    """

    index, pit_id, slice_id, nb_slices, query, dry_run = task
    clientES = tools.elasticsearch_open_connection().options(request_timeout=REQUEST_TIMEOUT_S, retry_on_timeout=True, max_retries=MAX_RETRIES)
    stats = collections.Counter()
    search_after = None
    last_log = time.monotonic()

    while True:
        response = clientES.search(
            pit={"id": pit_id, "keep_alive": PIT_KEEP_ALIVE},
            slice={"id": slice_id, "max": nb_slices} if nb_slices > 1 else None,
            size=tools.queries.QUERY_NB_RESULT,
            query=query,
            source=["phyPayload", "extra_infos"] if dry_run else ["phyPayload"],
            sort=["_shard_doc"],
            search_after=search_after,
            request_cache=False,
        )
        hits = response["hits"]["hits"]

        # one update per doc
        actions = []
        for doc in hits:
            phyPayload = doc.get("_source", {}).get("phyPayload")

            #we MUST have phyPayload
            if phyPayload is None:
                LOGGER.error("** Decoding the Loraframe: the doc " + doc["_id"] + " has no phyPayload")
                stats["no_phyPayload"] += 1
                continue

            extra_infos = lorawan_dissector.process_phypayload(phyPayload)
            stats["decoded"] += 1

            if dry_run:
                stats["identical" if doc["_source"].get("extra_infos") == extra_infos else "different"] += 1
            else:
                actions.append({
                    "_op_type": "update",
                    "_index": index,
                    "_id": doc["_id"],
                    "script": {"source": SCRIPT_SET_EXTRA_INFOS, "lang": "painless", "params": {"extra_infos": extra_infos}},
                })

        #push the updates
        if len(actions) > 0:
            for okay, result in streaming_bulk(client=clientES, actions=actions, chunk_size=BULK_CHUNK_SIZE, raise_on_error=False, max_retries=3):
                if okay:
                    stats["updated"] += 1
                else:
                    stats["failed"] += 1
                    LOGGER.error("Update failed: " + str(result))

        if time.monotonic() - last_log > LOG_PERIOD_S:
            LOGGER.info("\tslice " + str(slice_id) + ": " + str(stats["decoded"]) + " documents decoded")
            last_log = time.monotonic()

        # last page
        if len(hits) < tools.queries.QUERY_NB_RESULT:
            break
        search_after = hits[-1]["sort"]

    clientES.transport.close()
    return(stats)




############################################################
#   MAIN
############################################################


def query_docs(reprocess_all):
    """ documents to decode: LoRa frames without extra_infos in the current version (or all the LoRa frames) """
    if reprocess_all:
        return({"bool": {"filter": [{"match": {"txInfo.modulation.type": "LORA"}}]}})
    return(tools.queries.QUERY_NOEXTRAINFO_EXIST)


# executable
if __name__ == "__main__":
    """Decode the LoRaWAN frames of the documents without (up to date) extra_infos, and update them
    """

    parser = argparse.ArgumentParser(description="Insert the extra_infos field (decoded LoRaWAN frame) in the documents")
    parser.add_argument('--index', default=myconfig.index_name, help="elastic search index (default: index_name in myconfig.py)")
    parser.add_argument('--all', action='store_true', help="decode all the LoRa frames, even those already up to date")
    parser.add_argument('--dry-run', action='store_true', help="write nothing: compare the decoded frames with the extra_infos already stored")
    parser.add_argument('--nb-proc', type=int, default=NB_PROC, help="number of slices processed in parallel")
    args = parser.parse_args()

    #elastic connection
    clientES = tools.elasticsearch_open_connection().options(request_timeout=REQUEST_TIMEOUT_S, retry_on_timeout=True, max_retries=MAX_RETRIES)
    query = query_docs(args.all)
    nb_docs = clientES.count(index=args.index, query=query)["count"]
    LOGGER.info("Index " + args.index + ": " + str(nb_docs) + " documents to decode (extra_infos version=" + lorawan_dissector.EXTRA_INFO_VERSION + ")" + (" [dry-run]" if args.dry_run else ""))
    if nb_docs == 0:
        LOGGER.info("No remaining entry without the right extra_infos field")
        exit(0)

    # one point in time shared by all the slices
    pit_id = clientES.open_point_in_time(index=args.index, keep_alive=PIT_KEEP_ALIVE)["id"]
    start = time.monotonic()
    stats = collections.Counter()
    pool = mp.Pool(args.nb_proc, initializer=_worker_init)
    try:
        tasks = [(args.index, pit_id, i, args.nb_proc, query, args.dry_run) for i in range(args.nb_proc)]
        for s in pool.imap_unordered(process_slice, tasks):
            stats += s
        pool.close()
    except KeyboardInterrupt:
        LOGGER.info("------- interrupted (ctrl-c): the documents already updated are kept, run again to continue -------")
        pool.terminate()
    finally:
        pool.join()
        try:
            clientES.close_point_in_time(id=pit_id)
        except Exception as e:
            LOGGER.warning("Cannot close the point in time: " + str(e))

    duration = time.monotonic() - start
    LOGGER.info("Done in " + str(round(duration)) + "s (" + str(round(stats["decoded"] / max(duration, 1e-9))) + " docs/s): " + str(dict(stats)))
    clientES.transport.close()
    exit(1 if stats["failed"] > 0 else 0)
