r"""Compare Spark physical plans (explain('formatted') text) side by side.

usage: python src\plan_diff.py LABEL=path [LABEL=path ...]
e.g.   python src\plan_diff.py baseline=baseline\q1_all_24mo\plan.txt v2=baseline\q1_fixed2_all\plan.txt
Prints a markdown table of operator counts and the Exchange / Sort / Window details.
"""
import re, sys
from collections import Counter

def read(path):
    raw = open(path, "rb").read()
    enc = "utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8"
    return raw.decode(enc, errors="replace")

def parse(text):
    """Return {node_id: (name, [detail lines])} from the numbered detail section."""
    nodes, cur = {}, None
    for line in text.splitlines():
        m = re.match(r"^\((\d+)\) (.+?)\s*$", line)
        if m:
            cur = int(m.group(1))
            nodes[cur] = (m.group(2).split(" ")[0] + (" parquet" if m.group(2).startswith("Scan parquet") else ""), [])
        elif cur is not None and line.strip():
            nodes[cur][1].append(line.strip())
    return nodes

def args(detail):
    for d in detail:
        if d.startswith("Arguments:"):
            return d[len("Arguments:"):].strip()
    return ""

def short(a, n=110):
    a = re.sub(r"#\d+L?", "", a)
    return a if len(a) <= n else a[:n] + "..."

def main(specs):
    plans = {}
    for s in specs:
        label, path = s.split("=", 1)
        plans[label] = parse(read(path))
    labels = list(plans)
    counts = {l: Counter(name for name, _ in plans[l].values()) for l in labels}
    ops = sorted({o for c in counts.values() for o in c},
                 key=lambda o: (-max(c[o] for c in counts.values()), o))
    print("| Operator | " + " | ".join(labels) + " |")
    print("| --- | " + " | ".join("---:" for _ in labels) + " |")
    for o in ops:
        print(f"| {o} | " + " | ".join(str(counts[l][o]) for l in labels) + " |")
    print()
    for l in labels:
        print(f"### {l}")
        for nid in sorted(plans[l]):
            name, det = plans[l][nid]
            if name in ("Exchange", "Sort", "Window", "BroadcastHashJoin", "SortMergeJoin"):
                print(f"- {name} ({nid}): {short(args(det))}")
        print()

if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    main(sys.argv[1:])