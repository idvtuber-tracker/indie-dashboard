"""
diagnose_subs.py — why isn't growth.html being generated?
Run it with the same environment as the dashboard build (AIVEN_DATABASE_URL,
HISTORY_DB_PATH). Read-only; does not write any pages.
Works with any version of dashboard_core.py that has the subscriber-growth code
(it does not depend on the newer logging helpers).
"""
from collections import Counter
import dashboard_core as dc

conn = dc.get_conn()
dc.load_subscriber_stats(conn)
pts, summ = dc._SUBS_POINTS, dc._SUBS

org_ids = {}
for org in dc.ORG_MAP.values():
    for e in org["channels"]:
        if len(e) > 2 and e[2]:
            org_ids[e[2]] = e[0]
db_ids = {r["channel_id"] for r in dc.get_channel_rows(conn)}


def outcome(cid: str) -> str:
    s = summ.get(cid)
    if s is None:
        return "no snapshot rows for this channel_id"
    if s.get("hidden"):
        return "subscriber count hidden (or latest snapshot empty)"
    if s.get("span", 0) < 1:
        return "only one snapshot date so far (need 2+)"
    return "WOULD GENERATE growth.html"


dates = sorted({d for p in pts.values() for d, _ in p})
print(f"\nSnapshot dates found overall : {len(dates)}"
      + (f"  ({dates[0]} -> {dates[-1]})" if dates else ""))
print(f"channel_ids with rows        : {len(pts)}")
print(f"ORG_MAP channels with rows   : {len(set(org_ids) & set(pts))} of {len(org_ids)}")
stray = sorted(set(pts) - set(org_ids))
print(f"rows for ids NOT in ORG_MAP  : {len(stray)}" + (f"  e.g. {stray[:3]}" if stray else ""))
print(f"ORG_MAP ids missing from DB `channels` table: {len(set(org_ids) - db_ids)}")

print("\nPer-channel outcome if a build ran now:")
for k, v in Counter(outcome(c) for c in org_ids).most_common():
    print(f"  {v:3d}  {k}")
for cid, name in list(org_ids.items())[:5]:
    p = pts.get(cid, [])
    print(f"  e.g. {name[:28]:28s} {len(p)} row(s), dates={[str(d) for d, _ in p][-3:]}")

if len(dates) < 2:
    print("\nVERDICT: only one snapshot date exists. Growth pages need two different "
          "dates, so none will be generated until the next daily snapshot lands.")
conn.close()
