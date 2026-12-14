from collections import defaultdict

from common import TABLE, WATERMARK, catalog


def missing(seqs):
    gaps, expected = [], seqs[0]
    for s in seqs:
        if s > expected:
            gaps.append(f"{expected}-{s - 1}" if s - 1 > expected else str(expected))
        expected = s + 1
    return gaps


def main():
    table = catalog().load_table(TABLE)
    rows = table.scan().to_arrow().to_pylist()
    print(f"{TABLE}: {len(rows)} rows, {len(table.snapshots())} snapshots, "
          f"exported through {table.properties.get(WATERMARK)}")

    per_window = defaultdict(int)
    seqs, keys = defaultdict(list), defaultdict(int)
    for r in rows:
        per_window[(r["window_start"], r["device"])] += 1
        seqs[r["device"]].append(r["seq"])
        keys[(r["device"], r["ts"])] += 1

    print("rows per window and device:")
    for (window, device), n in sorted(per_window.items()):
        print(f"  {window:%H:%M:%S} {device}: {n}")
    print("sequence numbers per device:")
    for device, s in sorted(seqs.items()):
        s.sort()
        gaps = missing(s)
        print(f"  {device}: seq {s[0]}-{s[-1]}, {len(s)} rows, " + (f"missing {gaps}" if gaps else "no gaps"))
    dupes = sum(1 for n in keys.values() if n > 1)
    print(f"duplicate (device, ts) rows: {dupes}")


if __name__ == "__main__":
    main()
