"""
diagnose_subs.py — why isn't growth.html being generated?
Run it with the same environment as the dashboard build (AIVEN_DATABASE_URL,
HISTORY_DB_PATH). Read-only; does not write any pages.
"""
from collections import Counter
import dashboard_core as dc

conn = dc.get_conn()
dc.load_subscriber_stats(conn)          # logs what was loaded (or why it failed)
pts, summ = dc._SUBS_POINTS, dc._SUBS

org_ids = {}
for org in dc.ORG_MAP.values():
    for e in org["channels"]:
        if len(e) > 2 and e[2]:
            org_ids[e[2]] = e[0]
db_ids = {r["channel_id"] for r in dc.get_channel_rows(conn)}

dates = sorted({d for p in pts.values() for d, _ in p})
print(f"\nSnapshot dates found overall : {len(dates)}"
      + (f"  ({dates[0]} -> {dates[-1]})" if dates else ""))
print(f"channel_ids with rows        : {len(pts)}")
print(f"ORG_MAP channels with rows   : {len(set(org_ids) & set(pts))} of {len(org_ids)}")
print(f"rows for ids NOT in ORG_MAP  : {len(set(pts) - set(org_ids))}"
      + (f"  e.g. {sorted(set(pts) - set(org_ids))[:3]}" if set(pts) - set(org_ids) else ""))
print(f"ORG_MAP ids missing from DB `channels` table: {len(set(org_ids) - db_ids)}")

reasons = Counter(dc._growth_skip_reason(cid) if not dc.has_growth(cid) else "WOULD GENERATE"
                  for cid in org_ids)
print("\nPer-channel outcome if build ran now:")
for k, v in reasons.most_common():
    print(f"  {v:3d}  {k}")
for cid, name in list(org_ids.items())[:5]:
    p = pts.get(cid, [])
    print(f"  e.g. {name[:28]:28s} {len(p)} row(s), dates={[str(d) for d, _ in p][-3:]}")
conn.close()
