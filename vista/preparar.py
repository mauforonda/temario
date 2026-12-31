#!/usr/bin/env python3
"""Construye el asset minimal `data/cobertura.json` para la vista estática.

Lee `../data/posts.parquet`, `../data/post_tema.parquet` y `../data/temas.parquet`
y exporta únicamente:
- el rango de fechas diario (hora de Bolivia, UTC-4) de los últimos N días,
- el catálogo minimal de temas con actividad en la ventana (`id`, `name`),
- los conteos diarios dispersos `[topic_id, day_index, posts]`,
- una muestra de las últimas 5 publicaciones (`[post_id, tweet_user, fecha, text]`)
  para los temas elegibles en los periodos de comparación (1d, 3d, 7d, 30d).

No incluye entidades ni sentimiento.

Uso:
    python preparar.py
    python preparar.py --dias 60
"""

from __future__ import annotations

import argparse
import json
import math
from datetime import timedelta
from pathlib import Path

import duckdb

DIR_VISTA = Path(__file__).resolve().parent
DIR_FUENTE = DIR_VISTA.parent / "data"
RUTA_SALIDA = DIR_VISTA / "data" / "cobertura.json"

PERIODOS_DIAS = (1, 3, 7, 30)
UMBRAL_MINIMO = 3
PARTICIPACION_MINIMA = 0.01
MUESTRA_POSTS = 5


def select_eligible_topics(
    n_days: int,
    topics_map: dict[int, str],
    counts: list[list[int]],
) -> set[int]:
    """Identifica temas que superan el filtro adaptativo en al menos un periodo."""
    series: dict[int, list[int]] = {tid: [0] * n_days for tid in topics_map}
    for tid, day_idx, posts in counts:
        series[tid][day_idx] = posts

    eligible: set[int] = set()
    for d in PERIODOS_DIAS:
        cur_s = max(0, n_days - d)
        prev_s = max(0, cur_s - d)
        total_cur = sum(sum(arr[cur_s:n_days]) for arr in series.values())
        umbral = max(UMBRAL_MINIMO, math.ceil(total_cur * PARTICIPACION_MINIMA))
        for tid, arr in series.items():
            delta = sum(arr[cur_s:n_days]) - sum(arr[prev_s:cur_s])
            if abs(delta) >= umbral:
                eligible.add(tid)
    return eligible


def build_asset(dias: int = 60) -> dict:
    posts_path = (DIR_FUENTE / "posts.parquet").as_posix()
    links_path = (DIR_FUENTE / "post_tema.parquet").as_posix()
    temas_path = (DIR_FUENTE / "temas.parquet").as_posix()

    con = duckdb.connect()
    max_date = con.execute(
        f"""
        SELECT MAX(CAST(created AT TIME ZONE 'America/La_Paz' AS DATE))
        FROM read_parquet('{posts_path}')
        WHERE created IS NOT NULL
        """
    ).fetchone()[0]

    if max_date is None:
        raise RuntimeError("No hay publicaciones con fecha válida en posts.parquet.")

    min_date = max_date - timedelta(days=dias - 1)
    days = [(min_date + timedelta(days=i)).isoformat() for i in range(dias)]
    day_to_idx = {d: i for i, d in enumerate(days)}

    rows = con.execute(
        f"""
        SELECT
            pt.topic_id,
            t.topic_name,
            CAST(p.created AT TIME ZONE 'America/La_Paz' AS DATE) AS fecha,
            COUNT(*) AS posts
        FROM read_parquet('{posts_path}') p
        JOIN read_parquet('{links_path}') pt USING (post_id)
        JOIN read_parquet('{temas_path}') t USING (topic_id)
        WHERE p.created IS NOT NULL
          AND CAST(p.created AT TIME ZONE 'America/La_Paz' AS DATE) BETWEEN ? AND ?
        GROUP BY 1, 2, 3
        ORDER BY 1, 3
        """,
        [min_date, max_date],
    ).fetchall()

    topics_map: dict[int, str] = {}
    counts: list[list[int]] = []
    for topic_id, topic_name, fecha, posts in rows:
        tid = int(topic_id)
        if tid not in topics_map:
            topics_map[tid] = str(topic_name)
        idx = day_to_idx.get(fecha.isoformat())
        if idx is not None:
            counts.append([tid, idx, int(posts)])

    eligible = select_eligible_topics(len(days), topics_map, counts)
    sample_posts: dict[str, list[list[str]]] = {}
    if eligible:
        ids_sql = ",".join(str(tid) for tid in sorted(eligible))
        post_rows = con.execute(
            f"""
            WITH ranked AS (
                SELECT
                    pt.topic_id,
                    p.post_id,
                    COALESCE(p.tweet_user, '') AS tweet_user,
                    strftime(p.created AT TIME ZONE 'America/La_Paz', '%Y-%m-%d') AS fecha,
                    COALESCE(p.text, '') AS text,
                    ROW_NUMBER() OVER (PARTITION BY pt.topic_id ORDER BY p.created DESC) AS rn
                FROM read_parquet('{posts_path}') p
                JOIN read_parquet('{links_path}') pt USING (post_id)
                WHERE pt.topic_id IN ({ids_sql})
                  AND p.created IS NOT NULL
            )
            SELECT topic_id, post_id, tweet_user, fecha, text
            FROM ranked
            WHERE rn <= {MUESTRA_POSTS}
            ORDER BY topic_id, rn
            """
        ).fetchall()
        for tid, post_id, tweet_user, fecha, text in post_rows:
            sample_posts.setdefault(str(int(tid)), []).append(
                [str(post_id), str(tweet_user), str(fecha), str(text).strip()]
            )

    con.close()

    topics = [
        {"id": tid, "name": name}
        for tid, name in sorted(topics_map.items(), key=lambda x: x[0])
    ]

    return {
        "max_date": max_date.isoformat(),
        "min_date": min_date.isoformat(),
        "days": days,
        "topics": topics,
        "counts": counts,
        "posts": sample_posts,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Genera vista/data/cobertura.json con conteos diarios y muestra de posts."
    )
    parser.add_argument(
        "--dias",
        type=int,
        default=60,
        help="Ventana de días a exportar (mínimo 60 para comparación de 1 mes).",
    )
    args = parser.parse_args()

    payload = build_asset(dias=max(60, args.dias))
    RUTA_SALIDA.parent.mkdir(parents=True, exist_ok=True)
    RUTA_SALIDA.write_text(
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        encoding="utf-8",
    )
    size_kb = RUTA_SALIDA.stat().st_size / 1024
    n_sample = sum(len(v) for v in payload["posts"].values())
    print(
        f"Escrito {RUTA_SALIDA} ({size_kb:.1f} KB): "
        f"{len(payload['topics'])} temas, {len(payload['counts'])} filas tema-día, "
        f"{n_sample} posts de muestra en {len(payload['posts'])} temas "
        f"({payload['min_date']} a {payload['max_date']})."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
