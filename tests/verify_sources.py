"""Live metadata checks. python3 -m tests.verify_sources"""
from datetime import date, timedelta

from papers import fetch, select
from sources import prepare


DAY = "2025-11-08"
CASES = (
    ("arxiv", "https://arxiv.org", "scheduling", 1),
    ("crossref", "https://www.crossref.org", "scheduling", 3),
    ("europepmc", "https://europepmc.org", "air pollution", 1),
)


def subscription(source, topic, limit):
    return dict(id="live-" + source, source=source, topic=topic, limit=limit, days=7,
                timezone="Asia/Shanghai", at="08:00")


def verify():
    for name, site, topic, limit in CASES:
        cfg = subscription(name, topic, limit)
        spec = prepare(site)
        papers = fetch(cfg, DAY, spec)
        assert spec["driver"] == name and papers, name
        for p in papers:
            published = date.fromisoformat(p["date"])
            assert date.fromisoformat(DAY) - timedelta(days=6) <= published <= date.fromisoformat(DAY)
            assert p["title"] and p["key"] and p["url"].startswith("https://")
        chosen = select(papers, cfg, [])["selected"]
        assert chosen, name
        assert not select(papers, cfg, {p["key"] for p in papers})["selected"]
        print(f"{name} 候选 {len(papers)} 篇，含摘要 {sum(bool(p['abstract']) for p in papers)} 篇，"
              f"首篇入选 {chosen[0]['url']}", flush=True)


if __name__ == "__main__":
    verify()
