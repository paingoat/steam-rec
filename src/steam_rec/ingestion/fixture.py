"""Deterministic synthetic dataset in the Kaggle v28 layout (games.csv, users.csv, recommendations.csv,
games_metadata.json), small enough for the Docker Spark cluster on a laptop (env "cluster", scale "fixture").

It has structure so the models have something to learn: items belong to genres, popularity is Zipf-like, users
prefer one or two genres, and review dates cover train / val / test of the global split (configs/base.yaml)."""

from __future__ import annotations

import csv
import json
from datetime import date, timedelta
from pathlib import Path

import numpy as np

GENRES = ["Action", "RPG", "Strategy", "Indie", "Simulation", "Puzzle", "Racing", "Horror"]
FILES = ["games.csv", "games_metadata.json", "users.csv", "recommendations.csv"]


def make_fixture(out: Path, n_users: int = 2000, n_items: int = 300, reviews_per_user: int = 20,
                 seed: int = 42, start: str = "2021-06-01", end: str = "2022-12-31") -> dict:
    rng = np.random.default_rng(seed)
    out.mkdir(parents=True, exist_ok=True)
    app_ids = 10_000 + np.arange(n_items) * 10
    genre = rng.integers(0, len(GENRES), n_items)
    pop = 1.0 / np.arange(1, n_items + 1) ** 0.8
    pop = pop[rng.permutation(n_items)]
    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    span = (d1 - d0).days

    with open(out / "games.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["app_id", "title", "date_release", "win", "mac", "linux", "rating", "positive_ratio",
                    "user_reviews", "price_final", "price_original", "discount", "steam_deck"])
        for i, a in enumerate(app_ids):
            price = round(float(rng.choice([0, 4.99, 9.99, 19.99, 29.99])), 2)
            w.writerow([int(a), f"Fixture {GENRES[genre[i]]} Game {i}", "2020-01-15", True, bool(i % 2), False,
                        "Very Positive", int(rng.integers(60, 99)), int(pop[i] * 10_000), price, price, 0.0, True])
    with open(out / "games_metadata.json", "w", encoding="utf-8") as f:
        for i, a in enumerate(app_ids):
            tags = [GENRES[genre[i]], GENRES[(genre[i] + 1) % len(GENRES)], "Singleplayer"]
            f.write(json.dumps({"app_id": int(a), "description": f"A {GENRES[genre[i]].lower()} game number {i} "
                                f"with {tags[1].lower()} elements.", "tags": tags}) + "\n")

    rows, rid = [], 0
    for u in range(n_users):
        likes = rng.choice(len(GENRES), size=int(rng.integers(1, 3)), replace=False)
        w_ = pop * np.where(np.isin(genre, likes), 6.0, 1.0)
        k = min(n_items, max(3, int(rng.poisson(reviews_per_user))))
        items = rng.choice(n_items, size=k, replace=False, p=w_ / w_.sum())
        days = np.sort(rng.integers(0, span + 1, size=k))
        for it, dd in zip(items, days, strict=True):
            rid += 1
            liked = bool(np.isin(genre[it], likes)) or rng.random() < 0.6
            rows.append((int(app_ids[it]), int(rng.integers(0, 5)), 0, (d0 + timedelta(days=int(dd))).isoformat(),
                         liked if rng.random() < 0.95 else not liked, round(float(rng.gamma(2.0, 15.0)), 1),
                         u + 1, rid))
    with open(out / "recommendations.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["app_id", "helpful", "funny", "date", "is_recommended", "hours", "user_id", "review_id"])
        w.writerows(rows)
    n_rev = np.bincount([r[6] for r in rows], minlength=n_users + 1)
    with open(out / "users.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["user_id", "products", "reviews"])
        for u in range(1, n_users + 1):
            w.writerow([u, int(n_rev[u]) + int(rng.integers(0, 50)), int(n_rev[u])])
    return {"dir": str(out), "users": n_users, "items": n_items, "reviews": len(rows)}
