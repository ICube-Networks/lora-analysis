#!/usr/bin/env python3

""" Enrich the dataset with dup_infos fields .

This scripts parses the dataset to identify duplicates
Same Phypayload with less than OFFSET_MINUTES_MAX of diff are considered as duplicates
They may have been received through different gateways.

A packet is a duplicate of the previous packet (sorted by phyPayload, then time) if:
- same phyPayload
- same PHY parameters (spreading factor, bandwidth, code rate, frequency)
- time difference with the previous packet <= OFFSET_MINUTES_MAX
Then, copy_of is the _id of the original packet (the first one of the chain), else, copy_of is its own _id.

One single pass over the index, sorted by (phyPayload, time):
- the index is read through a point in time (consistent snapshot, unique tie-breaker: no packet skipped
  at a page boundary, a chain of duplicates may span several pages)
- the next page is fetched while the current one is processed, and the updates are pushed in background threads
- only the documents whose dup_infos changes are updated (partial update: only the dup_infos field is sent)

Usage: python3 insert_dup_infos.py [--index INDEX] [--since YYYY-MM-DD] [--window MINUTES] [--force] [--dry-run]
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

# my tool functions in common for the analysis
import tools

# format
import argparse, collections, time
from datetime import datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor

#logs
import logging
logger_dup = logging.getLogger('dupinfo')
logger_dup.setLevel(logging.INFO)
logging.basicConfig(stream=sys.stdout)
logging.getLogger('elastic_transport.transport').setLevel(logging.WARNING)


# parameters
# version 1.0: window of 1, 0.5 then 60 minutes over time (same version number: the stored values were not consistent)
# version 1.1: window of 1 minute. The copies received by several gateways arrive within 1 s; identical frames a few
#              minutes apart are distinct transmissions (not duplicates)
DUP_INFO_VERSION = "1.1"
OFFSET_MINUTES_MAX = 1     # max offset to search for duplicates (length of the time window), number of minutes
                           # NB: change DUP_INFO_VERSION with this value, all the documents are then updated
BULK_CHUNK_SIZE = 5000     # number of updates per bulk request
NB_BULK_THREADS = 4        # bulk requests pushed in parallel (background)
PIT_KEEP_ALIVE = "10m"
LOG_PERIOD_S = 60
REQUEST_TIMEOUT_S = 120         # a request without answer is sent again (default of tools: 3000 s, the script may hang
MAX_RETRIES = 5                 # on a dead connection). The updates are idempotent: a retry is safe




############################################################
#           TOOLS
############################################################


def parse_time(es_time):
    """ ES time string -> datetime (fraction of second with 0 to 9 digits, e.g. 2020-10-05T19:08:35.262Z) """
    try:
        return(datetime.fromisoformat(es_time))
    except ValueError:
        return(datetime.strptime(tools.time.fixMicroseconds(es_time), tools.time.DATE_FORMAT_ELASTICSEARCH).replace(tzinfo=timezone.utc))


def phy_params(source):
    """ PHY parameters that must be identical for a duplicate """
    txInfo = source.get('txInfo', {})
    lora = txInfo.get('modulation', {}).get('lora', {})
    return((lora.get('spreadingFactor'), lora.get('bandwidth'), lora.get('codeRate'), txInfo.get('frequency')))




############################################################
#           DUPLICATE DETECTION (streaming)
############################################################


class DupDetector:
    """ Chains of duplicates, packet after packet (sorted by phyPayload, then time)

    The state is kept from one page to the next one
    """

    def __init__(self, offset_minutes_max=OFFSET_MINUTES_MAX):
        self.prev = None        # (phyPayload, phy params, time, copy_of) of the previous packet
        self.max_offset = timedelta(minutes=offset_minutes_max)

    def next(self, doc_id, source):
        """ :returns: the dup_infos of this packet """
        phyPayload = source.get('phyPayload')
        phy = phy_params(source)
        t = parse_time(source['time'])

        found = self.prev is not None and phyPayload == self.prev[0] and phy == self.prev[1] and t - self.prev[2] <= self.max_offset
        copy_of = self.prev[3] if found else doc_id
        self.prev = (phyPayload, phy, t, copy_of)

        return({'version': DUP_INFO_VERSION, 'is_duplicate': found, 'copy_of': copy_of}, t)




############################################################
#           MAIN
############################################################


def search_page(clientES, pit_id, query, search_after):
    return(clientES.search(
        pit={"id": pit_id, "keep_alive": PIT_KEEP_ALIVE},
        size=tools.queries.QUERY_NB_RESULT,
        query=query,
        source=["phyPayload", "time", "txInfo", "dup_infos"],
        sort=[{"phyPayload.keyword": "asc"}, {"time": "asc"}],       # + the tie-breaker of the point in time
        search_after=search_after,
        request_cache=False,
    ))


def push_updates(clientES, actions):
    """ bulk update (runs in a background thread) :returns: (nb updated, nb failed) """
    updated, failed = 0, 0
    for okay, result in streaming_bulk(client=clientES, actions=actions, chunk_size=BULK_CHUNK_SIZE, raise_on_error=False, max_retries=3):
        if okay:
            updated += 1
        else:
            failed += 1
            logger_dup.error("Update failed: " + str(result))
    return(updated, failed)


# executable
if __name__ == "__main__":
    """
    Executes the script to insert duplicate info in the elastic search dataset

    """

    parser = argparse.ArgumentParser(description="Insert the dup_infos field (duplicate detection) in the documents")
    parser.add_argument('--index', default=myconfig.index_name, help="elastic search index (default: index_name in myconfig.py)")
    parser.add_argument('--since', default=None, help="only update the packets received since this date (YYYY-MM-DD), the previous "
                        + str(OFFSET_MINUTES_MAX) + " minutes are read to find their originals (default: the whole index)")
    parser.add_argument('--window', type=float, default=OFFSET_MINUTES_MAX, help="max time between two copies of a packet, in minutes (default: "
                        + str(OFFSET_MINUTES_MAX) + "), with --dry-run only (the stored values must all use the window of DUP_INFO_VERSION)")
    parser.add_argument('--force', action='store_true', help="update all the documents, even if their dup_infos is unchanged")
    parser.add_argument('--dry-run', action='store_true', help="write nothing: compare with the dup_infos already stored")
    args = parser.parse_args()
    if args.window != OFFSET_MINUTES_MAX and not args.dry_run:
        parser.error("--window is only allowed with --dry-run (the window of version " + DUP_INFO_VERSION + " is " + str(OFFSET_MINUTES_MAX) + " minute(s))")

    #connections
    clientES = tools.elasticsearch_open_connection().options(request_timeout=REQUEST_TIMEOUT_S, retry_on_timeout=True, max_retries=MAX_RETRIES)

    # the packets to read
    since = None
    if args.since is None:
        query = {"match_all": {}}
    else:
        since = datetime.strptime(args.since, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        read_from = (since - timedelta(minutes=args.window)).strftime(tools.time.DATE_FORMAT_ELASTICSEARCH)
        query = {"bool": {"filter": [{"range": {"time": {"gte": read_from}}}]}}
    nb_docs = clientES.count(index=args.index, query=query)["count"]
    logger_dup.info("Index " + args.index + ": " + str(nb_docs) + " documents to read" + (" [dry-run]" if args.dry_run else ""))

    stats = collections.Counter()
    detector = DupDetector(args.window)
    pit_id = clientES.open_point_in_time(index=args.index, keep_alive=PIT_KEEP_ALIVE)["id"]
    reader = ThreadPoolExecutor(max_workers=1)                  # prefetch of the next page
    writers = ThreadPoolExecutor(max_workers=NB_BULK_THREADS)   # bulk updates in background
    pending = collections.deque()
    start = last_log = time.monotonic()

    try:
        next_page = reader.submit(search_page, clientES, pit_id, query, None)
        while True:
            response = next_page.result()
            pit_id = response.get("pit_id", pit_id)
            hits = response["hits"]["hits"]
            last_page = len(hits) < tools.queries.QUERY_NB_RESULT
            if not last_page:
                next_page = reader.submit(search_page, clientES, pit_id, query, hits[-1]["sort"])

            actions = []
            for doc in hits:
                source = doc["_source"]
                dup_infos, t = detector.next(doc["_id"], source)
                stats["read"] += 1
                if since is not None and t < since:
                    continue                    # only read to find the originals
                stats["duplicates"] += dup_infos["is_duplicate"]
                unchanged = source.get("dup_infos") == dup_infos
                stats["unchanged" if unchanged else "changed"] += 1
                if not args.dry_run and (args.force or not unchanged):
                    actions.append({"_op_type": "update", "_index": args.index, "_id": doc["_id"], "doc": {"dup_infos": dup_infos}})

            #push the updates (bounded number of pending bulk requests: the memory remains bounded)
            if len(actions) > 0:
                pending.append(writers.submit(push_updates, clientES, actions))
            while len(pending) > 2 * NB_BULK_THREADS or (last_page and len(pending) > 0):
                updated, failed = pending.popleft().result()
                stats["updated"] += updated
                stats["failed"] += failed

            if time.monotonic() - last_log > LOG_PERIOD_S:
                logger_dup.info("\t" + str(stats["read"]) + "/" + str(nb_docs) + " documents read (" + str(round(stats["read"] / (time.monotonic() - start))) + " docs/s), " + str(stats["changed"]) + " changed")
                last_log = time.monotonic()

            if last_page:
                break

    except KeyboardInterrupt:
        logger_dup.info("------- interrupted (ctrl-c): the documents already updated are kept, run again to continue -------")
    finally:
        reader.shutdown(wait=True, cancel_futures=True)
        writers.shutdown(wait=True)
        try:
            clientES.close_point_in_time(id=pit_id)
        except Exception as e:
            logger_dup.warning("Cannot close the point in time: " + str(e))

    duration = time.monotonic() - start
    logger_dup.info("Done in " + str(round(duration)) + "s (" + str(round(stats["read"] / max(duration, 1e-9))) + " docs/s): " + str(dict(stats)))
    clientES.transport.close()
    exit(1 if stats["failed"] > 0 else 0)
