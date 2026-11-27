""" Sensitivity analysis of the flow identification to DELTA_FCNT_ABS_MAX.

Several devices may share the same devAddr: extract_interpacket_distribution.segment_flows() splits
the packets of a devAddr into flows. A packet joins a flow only if the difference of frame counters
is below DELTA_FCNT_ABS_MAX. This script measures how the flows change with this parameter.

Steps (each one can be run separately, see --help):

1. fetch:  stratified sample of devAddrs (by number of packets), packets fetched once from elastic
           search and cached locally (exact reception time in ms + frame counter)
2. sweep:  flow identification for each value of DELTA, offline. Metrics vs the reference value
           (the current DELTA_FCNT_ABS_MAX): number of flows, packets in single-packet flows, PRR, adjusted
           Rand index (ARI) of the partition of the packets
3. synth:  ground truth by construction, from "clean" flows (one flow for the devAddr, high PRR):
           - collisions: two clean flows merged under the same devAddr, with a controlled offset of frame
             counters between both devices -> are they separated? which share of packets is merged?
           - losses: a burst of L lost frames injected in a clean flow -> is the flow split?
4. plot:   figures in figures/sensitivity_delta_fcnt_*.pdf (real data: one figure per metric), tables in the data directory (csv)

The fetch step can be stopped and restarted (devAddrs already cached are skipped).
"""

__authors__ = ("Fabrice Theoleyre")
__contact__ = ("fabrice.theoleyre@cnrs.fr")
__copyright__ = "CNRS"
__date__ = "2026"
__version__= "1.0"


# import the config folder
import sys
sys.path.insert(1, '../config')
sys.path.insert(1, '../tools')
sys.path.insert(1, '../preproc')

# configuration parameters
import myconfig

# flow identification
import extract_interpacket_distribution as eid

# numerical libraries
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import seaborn as sns
plt.rcParams['pdf.fonttype'] = 42
plt.rcParams['ps.fonttype'] = 42

#sys
import os, argparse, random
import multiprocessing as mp

#logs
import logging
logger = logging.getLogger('sensitivity_delta_fcnt')
logger.setLevel(logging.INFO)
logging.basicConfig(stream=sys.stdout)
logging.getLogger("fontTools.subset").setLevel(logging.WARNING)



# --------------------------------------------------------
#       PARAMETERS
# --------------------------------------------------------

# values of DELTA_FCNT_ABS_MAX to test (the fCnt field in the frame header has 16 bits)
DELTAS = [2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000, 65536]
# reference value: metrics "vs reference" and source flows of the synthetic tests
# (the current value is eid.DELTA_FCNT_ABS_MAX)
DELTA_REF = 2000

# strata of devAddrs, by number of (non duplicated) packets: [min, max]
# devAddrs with one packet only are not concerned (always one flow)
STRATA = [
    ("2-10",      2,      10),
    ("11-100",    11,     100),
    ("101-1k",    101,    1000),
    ("1k-10k",    1001,   10000),
    (">10k",      10001,  10**12),
]
SAMPLE_SIZE = {"2-10": 400, "11-100": 400, "101-1k": 300, "1k-10k": 150, ">10k": 30}
SEED = 1

# source flows (ground truth by construction for the synthetic tests)
CLEAN_MIN_PKTS = 50             # at least this number of packets
CLEAN_MIN_PRR = 0.5             # packet reception ratio (upper quartile of the flows)
SYNTH_MAX_PKTS = 2000           # clean flows truncated to bound the computation time
NB_COLLISIONS = 500             # number of pairs of flows merged
FCNT_OFFSETS = [10, 100, 1000, 10000]           # offset of frame counters between both devices (collisions)
BURST_SIZES = [10, 100, 1000, 5000, 20000]     # number of lost frames injected

PRR_MIN_PKTS = 10               # PRR computed for the flows with at least this number of packets

NB_PROC = 8

# files
DIR_DATA = myconfig.directory_data + '/sensitivity_delta_fcnt/'
FILENAME_SAMPLE = DIR_DATA + 'sample.csv'
SUFFIX_REF = '_ref' + str(DELTA_REF)           # results depend on the reference value
FILENAME_SWEEP_DEVADDR = DIR_DATA + 'sweep_per_devAddr' + SUFFIX_REF + '.csv'
FILENAME_SWEEP_PRR = DIR_DATA + 'sweep_prr' + SUFFIX_REF + '.csv'
FILENAME_SWEEP_SUMMARY = DIR_DATA + 'sweep_summary' + SUFFIX_REF + '.csv'
FILENAME_SYNTH_COLLISIONS = DIR_DATA + 'synth_collisions' + SUFFIX_REF + '.csv'
FILENAME_SYNTH_LOSSES = DIR_DATA + 'synth_losses' + SUFFIX_REF + '.csv'
DIR_FIGURES = 'figures/'

MARKERS = ["o", "s", "^", "D", "v"]
COLOR_REF = ".35"                        # vertical line for the reference value



# --------------------------------------------------------
#       TOOLS
# --------------------------------------------------------

def filename_packets(devAddr):
    return(DIR_DATA + 'pkts_' + devAddr + '.parquet')


def load_packets(devAddr):
    """ packets of a devAddr (cache): epoch_ms, fCnt in chronological order """
    df = pd.read_parquet(filename_packets(devAddr))
    return(df['epoch_ms'].tolist(), df['fCnt'].tolist())


def stratum_of(nb_pkts):
    for name, nmin, nmax in STRATA:
        if nmin <= nb_pkts <= nmax:
            return(name)
    return(None)


def adjusted_rand_index(labels_a, labels_b):
    """ Adjusted Rand index between two partitions (1: identical, ~0: random agreement) """
    if list(labels_a) == list(labels_b):
        return(1.0)         # flows are numbered by order of creation: same partition <=> same labels
    labels_a = np.asarray(labels_a, dtype='int64')
    labels_b = np.asarray(labels_b, dtype='int64')
    n = len(labels_a)
    comb2 = lambda x: x * (x - 1) / 2
    # sparse contingency table: only the non empty cells (a dense one may have billions of cells)
    cells = np.unique(labels_a * (labels_b.max() + 1) + labels_b, return_counts=True)[1]
    sum_ij = comb2(cells.astype(float)).sum()
    sum_a = comb2(np.bincount(labels_a).astype(float)).sum()
    sum_b = comb2(np.bincount(labels_b).astype(float)).sum()
    expected = sum_a * sum_b / comb2(n)
    max_index = (sum_a + sum_b) / 2
    if max_index == expected:
        return(0.0)         # degenerate case (e.g. one cluster vs only singletons), and partitions differ
    return((sum_ij - expected) / (max_index - expected))


def flows_stats(flow_id, fCnt):
    """ per flow: number of packets and PRR (nb_pkts-1)/(fCnt_last-fCnt_1st), as 1/mean(fCnt_diff) """
    df = pd.DataFrame({'flow': flow_id, 'fCnt': fCnt})
    g = df.groupby('flow', sort=False)['fCnt']
    stats = pd.DataFrame({'nb_pkts': g.size(), 'fCnt_1st': g.first(), 'fCnt_last': g.last()})
    span = stats['fCnt_last'] - stats['fCnt_1st']
    stats['prr'] = np.where(span > 0, (stats['nb_pkts'] - 1) / span.where(span > 0, 1), np.nan)
    return(stats)



# --------------------------------------------------------
#       1. SAMPLE + FETCH
# --------------------------------------------------------

def build_sample():
    """ stratified sample of devAddrs, from the number of packets in the dataset already processed """
    pd_all_flows = eid.load_from_disk()
    nb_pkts = pd_all_flows.groupby('devAddr')['nb_pkts'].sum()
    rows = []
    for name, nmin, nmax in STRATA:
        candidates = nb_pkts[(nb_pkts >= nmin) & (nb_pkts <= nmax)]
        n = min(SAMPLE_SIZE[name], len(candidates))
        chosen = candidates.sample(n=n, random_state=SEED)
        logger.info("stratum " + name + ": " + str(n) + " devAddrs sampled out of " + str(len(candidates)))
        rows.append(pd.DataFrame({'devAddr': chosen.index, 'nb_pkts_dataset': chosen.values}))
    logger.info(str((nb_pkts == 1).sum()) + " devAddrs with one packet (not concerned) out of " + str(len(nb_pkts)))
    sample = pd.concat(rows, ignore_index=True)
    sample.to_csv(FILENAME_SAMPLE, index=False)
    return(sample)


def _fetch_one(devAddr):
    """ fetch the packets of one devAddr and cache them (worker of the pool) """
    try:
        pkts = eid.es_get_packets_devAddr(devAddr)
    except Exception as e:
        logger.error("fetch failed for " + devAddr + ": " + repr(e))
        return(devAddr, None)
    df = pd.DataFrame({'epoch_ms': pkts['epoch_ms'], 'fCnt': pkts['fCnt']}, dtype='int64')
    df.to_parquet(filename_packets(devAddr) + '.tmp')
    os.replace(filename_packets(devAddr) + '.tmp', filename_packets(devAddr))     # atomic: no partial file if interrupted
    return(devAddr, len(df))


def fetch():
    os.makedirs(DIR_DATA, exist_ok=True)
    sample = pd.read_csv(FILENAME_SAMPLE, dtype={'devAddr': str}) if os.path.exists(FILENAME_SAMPLE) else build_sample()
    # largest first (long tail otherwise)
    todo = sample.sort_values('nb_pkts_dataset', ascending=False)
    todo = [d for d in todo['devAddr'] if not os.path.exists(filename_packets(d))]
    logger.info("fetch: " + str(len(todo)) + " devAddrs to read in elastic search (" + str(len(sample) - len(todo)) + " already cached)")
    with mp.Pool(NB_PROC, initializer=eid._worker_init) as pool:
        for i, (devAddr, n) in enumerate(pool.imap_unordered(_fetch_one, todo), 1):
            logger.info("\t[" + str(i) + "/" + str(len(todo)) + "] " + devAddr + "\t" + str(n) + " packets")



# --------------------------------------------------------
#       2. SWEEP ON REAL DATA
# --------------------------------------------------------

def _sweep_one(devAddr):
    """ all the values of DELTA for one devAddr (worker of the pool) """
    epoch_ms, fCnt = load_packets(devAddr)
    stratum = stratum_of(len(fCnt))
    if stratum is None:
        return([], [])
    ref_labels = eid.segment_flows(epoch_ms, fCnt, delta_fcnt=DELTA_REF)[0]
    rows, prr_rows = [], []
    for delta in DELTAS:
        labels = eid.segment_flows(epoch_ms, fCnt, delta_fcnt=delta)[0]
        stats = flows_stats(labels, fCnt)
        rows.append({
            'devAddr': devAddr, 'stratum': stratum, 'delta': delta, 'nb_pkts': len(fCnt),
            'nb_flows': len(stats), 'nb_flows_single': int((stats['nb_pkts'] == 1).sum()),
            'ari_vs_ref': adjusted_rand_index(labels, ref_labels),
        })
        for prr in stats.loc[stats['nb_pkts'] >= PRR_MIN_PKTS, 'prr'].dropna():
            prr_rows.append({'stratum': stratum, 'delta': delta, 'prr': prr})
    return(rows, prr_rows)


def summarize_sweep(per_devAddr):
    """ summary per stratum (+ all strata), from the per-devAddr results of the sweep """
    def summarize(df):
        ref = df[df['delta'] == DELTA_REF].set_index('devAddr')['nb_flows']
        out = df.groupby('delta').apply(lambda g: pd.Series({
            'nb_devAddrs': len(g),
            'nb_flows': g['nb_flows'].sum(),
            'nb_flows_rel_ref': g['nb_flows'].sum() / ref.sum(),
            'share_single_pkt_flows': g['nb_flows_single'].sum() / g['nb_flows'].sum(),
            'share_pkts_in_single': g['nb_flows_single'].sum() / g['nb_pkts'].sum(),
            'ari_pkt_weighted': np.average(g['ari_vs_ref'], weights=g['nb_pkts']),
            'share_devAddr_unchanged': (g['ari_vs_ref'] == 1).mean(),
        }), include_groups=False)
        return(out)
    summary = pd.concat(
        [summarize(g).assign(stratum=s) for s, g in per_devAddr.groupby('stratum')] + [summarize(per_devAddr).assign(stratum='all')]
    ).reset_index()
    summary.to_csv(FILENAME_SWEEP_SUMMARY, index=False)
    return(summary)


def sweep():
    devAddrs = pd.read_csv(FILENAME_SAMPLE, dtype={'devAddr': str})['devAddr']
    devAddrs = [d for d in devAddrs if os.path.exists(filename_packets(d))]
    logger.info("sweep: " + str(len(devAddrs)) + " devAddrs x " + str(len(DELTAS)) + " values of DELTA")
    rows, prr_rows = [], []
    with mp.Pool(NB_PROC) as pool:
        for r, p in pool.imap_unordered(_sweep_one, devAddrs, chunksize=4):
            rows += r
            prr_rows += p
    per_devAddr = pd.DataFrame(rows)
    per_devAddr.to_csv(FILENAME_SWEEP_DEVADDR, index=False)
    pd.DataFrame(prr_rows).to_csv(FILENAME_SWEEP_PRR, index=False)

    summarize_sweep(per_devAddr)
    logger.info("sweep: results in " + FILENAME_SWEEP_SUMMARY)



# --------------------------------------------------------
#       3. SYNTHETIC GROUND TRUTH
# --------------------------------------------------------

def clean_flows():
    """ source flows for the synthetic tests: flows identified at the reference DELTA, with enough packets and a high PRR

    The passive capture receives only a fraction of the frames (median PRR ~0.3): a high PRR selects regular flows
    """
    per_devAddr = pd.read_csv(FILENAME_SWEEP_DEVADDR, dtype={'devAddr': str})
    candidates = per_devAddr[(per_devAddr['delta'] == DELTA_REF) & (per_devAddr['nb_pkts'] >= CLEAN_MIN_PKTS)]
    flows = []
    for devAddr in candidates['devAddr']:
        epoch_ms, fCnt = load_packets(devAddr)
        labels = np.array(eid.segment_flows(epoch_ms, fCnt, delta_fcnt=DELTA_REF)[0])
        epoch_ms, fCnt = np.array(epoch_ms, dtype='int64'), np.array(fCnt, dtype='int64')
        for flow in range(labels.max() + 1):
            t, f = epoch_ms[labels == flow][:SYNTH_MAX_PKTS], fCnt[labels == flow][:SYNTH_MAX_PKTS]
            if len(f) >= CLEAN_MIN_PKTS and (len(f) - 1) / (f[-1] - f[0]) >= CLEAN_MIN_PRR:
                flows.append((devAddr + '_' + str(flow), t, f))
    logger.info("synth: " + str(len(flows)) + " source flows")
    return(flows)


def _collision_one(task):
    """ merge flow B into flow A: B shifted in time to start during A, and its frame counters shifted to start
    at fCnt(A) + offset (fCnt of A at this time). For each offset and each DELTA:
    - separated: the two devices are perfectly identified (ARI = 1)
    - merged: share of the packets of B put in a flow that also contains packets of A
    """
    (name_a, t_a, f_a), (name_b, t_b, f_b), u = task
    t_b = t_b - t_b[0] + t_a[0] + int(u * (t_a[-1] - t_a[0]))
    fCnt_a_now = f_a[max(np.searchsorted(t_a, t_b[0]) - 1, 0)]
    t = np.concatenate([t_a, t_b])
    truth = np.concatenate([np.zeros(len(t_a), dtype=int), np.ones(len(t_b), dtype=int)])
    order = np.argsort(t, kind='stable')
    t, truth = t[order], truth[order]
    rows = []
    for offset in FCNT_OFFSETS:
        f = np.concatenate([f_a, f_b - f_b[0] + fCnt_a_now + offset])[order]   # NB: not wrapped at 2^16
        for delta in DELTAS:
            labels = np.array(eid.segment_flows(t.tolist(), f.tolist(), delta_fcnt=delta)[0])
            flows_with_a = np.unique(labels[truth == 0])
            rows.append({'flow_a': name_a, 'flow_b': name_b, 'offset': offset, 'delta': delta,
                         'ari': adjusted_rand_index(labels, truth),
                         'merged': np.isin(labels[truth == 1], flows_with_a).mean(),
                         'nb_flows': labels.max() + 1})
    return(rows)


def _loss_one(task):
    """ burst of L lost frames after packet k: later packets shifted by L frames and L x the period """
    name, t, f, k = task
    period = np.median(np.diff(t) / np.diff(f))
    rows = []
    for burst in BURST_SIZES:
        t2 = t.copy(); f2 = f.copy()
        t2[k:] += int(round(burst * period))
        f2[k:] += burst               # NB: not wrapped at 2^16, we study DELTA alone
        for delta in DELTAS:
            labels = eid.segment_flows(t2.tolist(), f2.tolist(), delta_fcnt=delta)[0]
            rows.append({'flow': name, 'burst': burst, 'gap_hours': burst * period / 3.6e6, 'delta': delta, 'split': max(labels) > 0})
    return(rows)


def synth():
    rng = random.Random(SEED)
    flows = clean_flows()
    if len(flows) < 2:
        logger.error("synth: not enough clean flows")
        return
    collisions = []
    for _ in range(NB_COLLISIONS):
        a, b = rng.sample(flows, 2)
        while a[0].split('_')[0] == b[0].split('_')[0]:        # two different devAddrs
            a, b = rng.sample(flows, 2)
        collisions.append((a, b, rng.random()))
    losses = [(name, t, f, rng.randint(1, len(f) - 1)) for name, t, f in flows]
    with mp.Pool(NB_PROC) as pool:
        rows = [r for rs in pool.imap_unordered(_collision_one, collisions, chunksize=8) for r in rs]
        pd.DataFrame(rows).to_csv(FILENAME_SYNTH_COLLISIONS, index=False)
        rows = [r for rs in pool.imap_unordered(_loss_one, losses, chunksize=8) for r in rs]
        pd.DataFrame(rows).to_csv(FILENAME_SYNTH_LOSSES, index=False)
    logger.info("synth: results in " + FILENAME_SYNTH_COLLISIONS + " and " + FILENAME_SYNTH_LOSSES)



# --------------------------------------------------------
#       4. PLOTS
# --------------------------------------------------------

def _style_axis(ax, ylabel, ylim=None):
    ax.set_xscale('log')
    ax.set_xticks(DELTAS)
    ax.set_xticklabels([str(d) if d in (2, 10, 100, 1000, 10000, 65536) else '' for d in DELTAS])
    ax.minorticks_off()
    ax.set_xlabel("FCNT_DIFF")
    ax.set_ylabel(ylabel)
    if ylim is not None:
        ax.set_ylim(*ylim)
    ax.axvline(DELTA_REF, color=COLOR_REF, linestyle='--', linewidth=1.2, zorder=1.5)


def _ref_handle():
    """ legend entry for the vertical line (current value) """
    return(matplotlib.lines.Line2D([], [], color=COLOR_REF, linestyle='--', linewidth=1, label="Reference value (" + str(DELTA_REF) + ")"))


def _lineplot(ax, data, y, hue, hue_order):
    """ one line per value of hue, with markers (seaborn) """
    sns.lineplot(data=data, x='delta', y=y, hue=hue, hue_order=hue_order, style=hue, style_order=hue_order,
                 markers=MARKERS[:len(hue_order)], dashes=False, errorbar=None, ax=ax)


def _legend(ax, title=None, **kwargs):
    """ legend of the series + the reference value """
    handles, labels = ax.get_legend_handles_labels()
    ax.legend(handles=handles + [_ref_handle()], title=title, **kwargs)
    return(handles + [_ref_handle()])


def plot():
    os.makedirs(DIR_FIGURES, exist_ok=True)
    summary = summarize_sweep(pd.read_csv(FILENAME_SWEEP_DEVADDR, dtype={'devAddr': str}))
    prr = pd.read_csv(FILENAME_SWEEP_PRR)
    strata = [s[0] for s in STRATA]
    summary = summary[summary['stratum'].isin(strata)]

    sns.set()
    sns.set_theme()
    sns.set(font_scale=1)

    # -- real data: one figure per metric, one series per stratum --
    prr_median = prr.groupby(['stratum', 'delta'])['prr'].median().reset_index()
    panels = [
        ('nb_flows', summary, 'nb_flows_rel_ref', "Number of flows\n(relative to FCNT_DIFF=" + str(DELTA_REF) + ")", None),
        ('single_pkt', summary, 'share_pkts_in_single', "Share of packets\nin single-packet flows", (0, 1)),
        ('ari', summary, 'ari_pkt_weighted', "Adjusted Rand index\nvs FCNT_DIFF=" + str(DELTA_REF), (0, 1.02)),
        ('prr', prr_median, 'prr', "Median PRR of the flows\n(>= " + str(PRR_MIN_PKTS) + " packets)", (0, 1.02)),
    ]
    for name, data, col, ylabel, ylim in panels:
        fig, ax = plt.subplots(figsize=(6, 4))
        _lineplot(ax, data, col, 'stratum', strata)
        _style_axis(ax, ylabel, ylim)
        if col == 'nb_flows_rel_ref':
            ax.set_yscale('log')
        _legend(ax, title="Packets per devAddr", loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=3, frameon=False)
        fig.tight_layout()
        fig.savefig(DIR_FIGURES + "sensitivity_delta_fcnt_real_" + name + SUFFIX_REF + ".pdf", bbox_inches="tight", pad_inches=0.02)
        plt.close(fig)

    # -- synthetic: one figure for the collisions, one for the losses --
    if os.path.exists(FILENAME_SYNTH_COLLISIONS):
        col = pd.read_csv(FILENAME_SYNTH_COLLISIONS)
        col['separated'] = col['ari'] == 1
        col = col.groupby(['offset', 'delta'])[['separated', 'merged']].mean().reset_index()
        col['offset'] = col['offset'].astype(str)
        offsets = [str(o) for o in FCNT_OFFSETS]
        for name, y, ylabel in [('separated', 'separated', "Collisions: share of pairs\nperfectly separated"),
                                ('merged', 'merged', "Collisions: share of packets\nof B merged with A")]:
            fig, ax = plt.subplots(figsize=(6, 4))
            _lineplot(ax, col, y, 'offset', offsets)
            _style_axis(ax, ylabel, (0, 1.02))
            _legend(ax, title="fCnt offset between both devices", loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=3, frameon=False)
            fig.tight_layout()
            fig.savefig(DIR_FIGURES + "sensitivity_delta_fcnt_synthetic_collisions_" + name + SUFFIX_REF + ".pdf", bbox_inches="tight", pad_inches=0.02)
            plt.close(fig)
    if os.path.exists(FILENAME_SYNTH_LOSSES):
        los = pd.read_csv(FILENAME_SYNTH_LOSSES)
        los = los.groupby(['burst', 'delta'])['split'].mean().reset_index()
        los['burst'] = los['burst'].astype(str)
        bursts = [str(b) for b in BURST_SIZES]
        fig, ax = plt.subplots(figsize=(6, 4))
        _lineplot(ax, los, 'split', 'burst', bursts)
        _style_axis(ax, "Losses: share of flows split", (0, 1.02))
        _legend(ax, title="Lost frames (burst)", loc="lower center", bbox_to_anchor=(0.5, 1.01), ncol=3, frameon=False)
        fig.tight_layout()
        fig.savefig(DIR_FIGURES + "sensitivity_delta_fcnt_synthetic_losses" + SUFFIX_REF + ".pdf", bbox_inches="tight", pad_inches=0.02)
        plt.close(fig)
    logger.info("plot: figures in " + DIR_FIGURES + "sensitivity_delta_fcnt_*.pdf")



# --------------------------------------------------------
#       MAIN
# --------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Sensitivity of the flow identification to DELTA_FCNT_ABS_MAX")
    parser.add_argument('steps', nargs='*', default=['fetch', 'sweep', 'synth', 'plot'],
                        choices=['fetch', 'sweep', 'synth', 'plot'], help="steps to run (default: all)")
    args = parser.parse_args()

    for step in ['fetch', 'sweep', 'synth', 'plot']:
        if step in args.steps:
            logger.info("------- " + step + " -------")
            globals()[step]()
