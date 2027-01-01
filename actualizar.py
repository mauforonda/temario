#!/usr/bin/env python3
"""Mantiene una copia local incremental del catálogo de temas y publicaciones.

Tablas generadas (Parquet):
- `data/temas.parquet`
- `data/posts.parquet`
- `data/post_tema.parquet`

Requiere la variable de entorno `API_BASE_URL`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pandas as pd
import requests

def get_base_url() -> str:
    raw = os.environ.get("API_BASE_URL", "").strip()
    if not raw:
        raise RuntimeError("Falta definir la variable de entorno API_BASE_URL.")
    return raw if raw.endswith("/") else f"{raw}/"


BASE_URL = ""
PAGE_LIMIT = 100
TIMEOUT = 45
MAX_RETRIES = 4
TWITTER_EPOCH_MS = 1288834974657

DIR_FUENTE = Path(__file__).resolve().parent
DIR_DATOS = DIR_FUENTE / "data"
RUTA_TEMAS = DIR_DATOS / "temas.parquet"
RUTA_POSTS = DIR_DATOS / "posts.parquet"
RUTA_POST_TEMA = DIR_DATOS / "post_tema.parquet"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def snowflake_to_utc(post_id: str) -> pd.Timestamp | None:
    """Extrae el timestamp UTC real desde un Snowflake ID de Twitter/X."""
    if not post_id.isdigit():
        return None
    val = int(post_id)
    if val < (1 << 41):
        return None
    ms = (val >> 22) + TWITTER_EPOCH_MS
    return pd.Timestamp(ms, unit="ms", tz="UTC")


def normalize_created_utc(post_id: str, created: pd.Timestamp) -> pd.Timestamp:
    """Corrige `created` si la API devolvió hora local sin offset (etiquetada como UTC).

    Compara contra el timestamp UTC exacto del Snowflake ID (`post_id`). Si la
    diferencia coincide (±60 s) con un desplazamiento entero de horas (1..14 h,
    p. ej. +4 h cuando la API entrega hora de Bolivia sin zona horaria), aplica
    ese desplazamiento exacto para almacenar UTC real. Es idempotente y se adapta
    automáticamente si la API vuelve a devolver UTC en el futuro.
    """
    if pd.isna(created):
        return created
    sf_utc = snowflake_to_utc(post_id)
    if sf_utc is None:
        return created
    diff_sec = (sf_utc - created).total_seconds()
    offset_hours = round(diff_sec / 3600.0)
    if 1 <= abs(offset_hours) <= 14 and abs(diff_sec - offset_hours * 3600.0) <= 60.0:
        return created + pd.Timedelta(hours=offset_hours)
    return created


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    **kwargs,
) -> requests.Response:
    last_err: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.request(method, url, timeout=TIMEOUT, **kwargs)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(
                    f"HTTP {resp.status_code}: {resp.text[:200]}", response=resp
                )
            resp.raise_for_status()
            return resp
        except Exception as err:
            last_err = err
            if attempt < MAX_RETRIES:
                time.sleep(min(2**attempt, 15))
    raise RuntimeError(f"Fallo tras {MAX_RETRIES} intentos en {url}: {last_err}")


def fetch_catalog() -> pd.DataFrame:
    with requests.Session() as session:
        resp = request_with_retry(session, "GET", f"{BASE_URL}get_list_topic")
        data = resp.json()
    df = pd.DataFrame(data)
    df["topic_id"] = df["topic_id"].astype("int64")
    df["topic_name"] = df["topic_name"].astype("string")
    df["first_seen"] = pd.to_datetime(df["first_seen"], errors="coerce").dt.date
    df["last_seen"] = pd.to_datetime(df["last_seen"], errors="coerce", utc=True)
    df["total_posts"] = df["total_posts"].astype("int64")
    return df[["topic_id", "topic_name", "first_seen", "last_seen", "total_posts"]]


def fetch_topic_posts(
    topic_id: int,
    *,
    start_date: str | None = None,
) -> tuple[int, list[dict]]:
    """Descarga todas las páginas de un tema (o desde `start_date` si se indica)."""
    posts: list[dict] = []
    seen: set[str] = set()
    page = 1
    with requests.Session() as session:
        while True:
            payload: dict = {
                "topicId": int(topic_id),
                "page": page,
                "limit": PAGE_LIMIT,
            }
            if start_date:
                payload["startDate"] = start_date
            resp = request_with_retry(
                session, "POST", f"{BASE_URL}get_topic", json=payload
            )
            raw = resp.json()
            batch = (
                raw
                if isinstance(raw, list)
                else (
                    raw.get("resultado")
                    or raw.get("items")
                    or raw.get("data")
                    or []
                )
            )
            if not batch:
                break
            new_count = 0
            for item in batch:
                pid = str(item.get("tweetid") or "").strip()
                if not pid or pid in seen:
                    continue
                seen.add(pid)
                posts.append(item)
                new_count += 1
            if len(batch) < PAGE_LIMIT or new_count == 0:
                break
            page += 1
    return topic_id, posts


def fetch_topic_posts_with_fallback(
    topic_id: int,
    *,
    start_date: str | None,
    expected_total: int,
    existing_post_ids: set[str],
) -> tuple[int, list[dict], bool]:
    """Descarga un tema y, si con `startDate` siguen faltando posts, reintenta completo."""
    _, items = fetch_topic_posts(topic_id, start_date=start_date)
    used_fallback = False
    if start_date is not None:
        fetched_ids = {
            str(item.get("tweetid") or "").strip()
            for item in items
            if str(item.get("tweetid") or "").strip()
        }
        known_total = len(existing_post_ids | fetched_ids)
        if known_total < expected_total:
            print(
                f"[FALLBACK] topic_id={topic_id}: startDate={start_date} dejó "
                f"{known_total}/{expected_total} posts; re-descargando completo.",
                flush=True,
            )
            _, items = fetch_topic_posts(topic_id, start_date=None)
            used_fallback = True
    return topic_id, items, used_fallback


def normalize_posts(
    topic_batches: list[tuple[int, list[dict]]],
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Separa los lotes descargados en `posts` y `post_tema`."""
    post_rows: dict[str, dict] = {}
    link_rows: set[tuple[str, int]] = set()

    for topic_id, items in topic_batches:
        for item in items:
            pid = str(item.get("tweetid") or "").strip()
            if not pid:
                continue
            link_rows.add((pid, int(topic_id)))
            if pid not in post_rows:
                entities = item.get("entities")
                post_rows[pid] = {
                    "post_id": pid,
                    "tweet_user": item.get("TweetUser"),
                    "created": item.get("created"),
                    "text": item.get("text"),
                    "categoria": item.get("categoria"),
                    "sentimiento": item.get("sentimiento"),
                    "persona": item.get("Persona"),
                    "organizacion": item.get("Organizacion"),
                    "locacion": item.get("Locacion"),
                    "entities_json": (
                        json.dumps(entities, ensure_ascii=False, separators=(",", ":"))
                        if entities
                        else None
                    ),
                }

    if post_rows:
        posts_df = pd.DataFrame(post_rows.values())
        parsed_created = pd.to_datetime(
            posts_df["created"], errors="coerce", utc=True
        )
        posts_df["created"] = pd.to_datetime(
            [
                normalize_created_utc(pid, ts)
                for pid, ts in zip(posts_df["post_id"], parsed_created)
            ],
            utc=True,
        )
    else:
        posts_df = pd.DataFrame(
            columns=[
                "post_id",
                "tweet_user",
                "created",
                "text",
                "categoria",
                "sentimiento",
                "persona",
                "organizacion",
                "locacion",
                "entities_json",
            ]
        )

    if link_rows:
        links_df = pd.DataFrame(list(link_rows), columns=["post_id", "topic_id"])
        links_df["topic_id"] = links_df["topic_id"].astype("int64")
    else:
        links_df = pd.DataFrame(columns=["post_id", "topic_id"])

    return posts_df, links_df


def atomic_write_parquet(con: duckdb.DuckDBPyConnection, query: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".parquet.tmp")
    con.execute(
        f"COPY ({query}) TO '{tmp.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    os.replace(tmp, dest)


def merge_and_save(
    catalog_df: pd.DataFrame,
    synced_state: dict[int, tuple[int, pd.Timestamp | None, datetime]],
    new_posts_df: pd.DataFrame,
    new_links_df: pd.DataFrame,
) -> tuple[int, int, int]:
    """Consolida tablas nuevas con las existentes usando DuckDB y guarda atómicamente."""
    con = duckdb.connect()

    # 1. Posts (upsert por post_id; conserva versión más reciente)
    con.register("new_posts", new_posts_df)
    if RUTA_POSTS.exists():
        con.execute(
            f"CREATE VIEW existing_posts AS SELECT * FROM read_parquet('{RUTA_POSTS.as_posix()}')"
        )
        posts_query = """
            SELECT
                post_id, tweet_user, created, text, categoria, sentimiento,
                persona, organizacion, locacion, entities_json
            FROM (
                SELECT *, 1 AS _prio FROM new_posts
                UNION ALL
                SELECT *, 2 AS _prio FROM existing_posts
            )
            QUALIFY ROW_NUMBER() OVER (PARTITION BY post_id ORDER BY _prio) = 1
            ORDER BY created DESC NULLS LAST, post_id
        """
    else:
        posts_query = """
            SELECT
                post_id, tweet_user, created, text, categoria, sentimiento,
                persona, organizacion, locacion, entities_json
            FROM new_posts
            QUALIFY ROW_NUMBER() OVER (PARTITION BY post_id) = 1
            ORDER BY created DESC NULLS LAST, post_id
        """
    atomic_write_parquet(con, posts_query, RUTA_POSTS)

    # 2. Relación post_tema (solo post_id y topic_id, sin atributos extra)
    con.register("new_links", new_links_df)
    if RUTA_POST_TEMA.exists():
        con.execute(
            f"CREATE VIEW existing_links AS SELECT * FROM read_parquet('{RUTA_POST_TEMA.as_posix()}')"
        )
        links_query = """
            SELECT DISTINCT CAST(post_id AS VARCHAR) AS post_id, CAST(topic_id AS BIGINT) AS topic_id
            FROM (
                SELECT post_id, topic_id FROM new_links
                UNION ALL
                SELECT post_id, topic_id FROM existing_links
            )
            ORDER BY topic_id, post_id
        """
    else:
        links_query = """
            SELECT DISTINCT CAST(post_id AS VARCHAR) AS post_id, CAST(topic_id AS BIGINT) AS topic_id
            FROM new_links
            ORDER BY topic_id, post_id
        """
    atomic_write_parquet(con, links_query, RUTA_POST_TEMA)

    # 3. Catálogo de temas con estado de sincronización actualizado
    temas_out = catalog_df.copy()
    temas_out["synced_posts"] = temas_out["topic_id"].map(
        lambda tid: synced_state[tid][0] if tid in synced_state else 0
    ).astype("int64")
    temas_out["synced_last_seen"] = pd.to_datetime(
        temas_out["topic_id"].map(
            lambda tid: synced_state[tid][1] if tid in synced_state else pd.NaT
        ),
        utc=True,
    )
    temas_out["synced_at"] = pd.to_datetime(
        temas_out["topic_id"].map(
            lambda tid: synced_state[tid][2] if tid in synced_state else pd.NaT
        ),
        utc=True,
    )
    con.register("temas_out", temas_out)
    atomic_write_parquet(
        con,
        """
        SELECT
            topic_id, topic_name, first_seen, last_seen, total_posts,
            synced_posts, synced_last_seen, synced_at
        FROM temas_out
        ORDER BY topic_id
        """,
        RUTA_TEMAS,
    )

    n_temas = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{RUTA_TEMAS.as_posix()}')"
    ).fetchone()[0]
    n_posts = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{RUTA_POSTS.as_posix()}')"
    ).fetchone()[0]
    n_links = con.execute(
        f"SELECT COUNT(*) FROM read_parquet('{RUTA_POST_TEMA.as_posix()}')"
    ).fetchone()[0]
    con.close()
    return n_temas, n_posts, n_links


def repair_existing_posts_timezone() -> int:
    """Repara en `posts.parquet` timestamps locales etiquetados como UTC usando Snowflake IDs.

    Operación idempotente: solo reescribe el archivo si detecta filas con un desfase
    exacto de horas enteras (1..14 h, ±60 s) respecto al Snowflake ID.
    """
    if not RUTA_POSTS.exists():
        return 0
    con = duckdb.connect()
    try:
        posts_sql = f"read_parquet('{RUTA_POSTS.as_posix()}')"
        calc_cte = f"""
            WITH calc AS (
                SELECT
                    *,
                    CASE
                        WHEN created IS NOT NULL
                         AND regexp_matches(post_id, '^[0-9]{{15,20}}$')
                        THEN (((TRY_CAST(post_id AS BIGINT) >> 22) + {TWITTER_EPOCH_MS}) / 1000.0)
                             - EPOCH(created)
                        ELSE NULL
                    END AS _diff_sec
                FROM {posts_sql}
            ),
            flagged AS (
                SELECT
                    *,
                    CASE
                        WHEN _diff_sec IS NOT NULL
                         AND ABS(ROUND(_diff_sec / 3600.0)) BETWEEN 1 AND 14
                         AND ABS(_diff_sec - ROUND(_diff_sec / 3600.0) * 3600.0) <= 60.0
                        THEN CAST(ROUND(_diff_sec / 3600.0) AS INTEGER)
                        ELSE 0
                    END AS _offset_h
                FROM calc
            )
        """
        n_fix = con.execute(
            f"{calc_cte} SELECT COUNT(*) FROM flagged WHERE _offset_h != 0"
        ).fetchone()[0]
        if n_fix == 0:
            return 0

        repair_query = f"""
            {calc_cte}
            SELECT
                post_id,
                tweet_user,
                CASE
                    WHEN _offset_h != 0 THEN created + (_offset_h * INTERVAL 1 HOUR)
                    ELSE created
                END AS created,
                text,
                categoria,
                sentimiento,
                persona,
                organizacion,
                locacion,
                entities_json
            FROM flagged
            ORDER BY created DESC NULLS LAST, post_id
        """
        atomic_write_parquet(con, repair_query, RUTA_POSTS)
        return int(n_fix)
    finally:
        con.close()


def load_existing_sync_state() -> dict[int, tuple[int, pd.Timestamp | None, datetime]]:
    if not RUTA_TEMAS.exists():
        return {}
    df = duckdb.sql(
        f"SELECT topic_id, synced_posts, synced_last_seen, synced_at FROM read_parquet('{RUTA_TEMAS.as_posix()}')"
    ).df()
    state: dict[int, tuple[int, pd.Timestamp | None, datetime]] = {}
    for row in df.itertuples(index=False):
        if pd.notna(row.synced_at):
            state[int(row.topic_id)] = (
                int(row.synced_posts or 0),
                row.synced_last_seen if pd.notna(row.synced_last_seen) else None,
                row.synced_at,
            )
    return state


def load_existing_topic_posts() -> dict[int, set[str]]:
    """Carga los `post_id` ya almacenados por `topic_id` desde `post_tema.parquet`."""
    if not RUTA_POST_TEMA.exists():
        return {}
    rows = duckdb.sql(
        f"SELECT topic_id, post_id FROM read_parquet('{RUTA_POST_TEMA.as_posix()}')"
    ).fetchall()
    by_topic: dict[int, set[str]] = {}
    for tid, pid in rows:
        by_topic.setdefault(int(tid), set()).add(str(pid))
    return by_topic


def select_topics_to_sync(
    catalog_df: pd.DataFrame,
    synced_state: dict[int, tuple[int, pd.Timestamp | None, datetime]],
    *,
    full: bool,
    only_topic_ids: set[int] | None,
    limit_topics: int | None,
    existing_link_counts: dict[int, int] | None = None,
) -> list[tuple[int, int, pd.Timestamp | None, str | None]]:
    """Devuelve lista de (topic_id, api_total_posts, api_last_seen, start_date_filter)."""
    tasks: list[tuple[int, int, pd.Timestamp | None, str | None]] = []
    for row in catalog_df.itertuples(index=False):
        tid = int(row.topic_id)
        if only_topic_ids is not None and tid not in only_topic_ids:
            continue
        api_total = int(row.total_posts)
        api_last = row.last_seen if pd.notna(row.last_seen) else None

        prev = synced_state.get(tid)
        if prev is None:
            # Tema nunca sincronizado: descarga completa
            tasks.append((tid, api_total, api_last, None))
            continue

        prev_total, prev_last, _ = prev
        actual_links = (
            existing_link_counts.get(tid, 0)
            if existing_link_counts is not None
            else prev_total
        )
        missing_all_links = (
            existing_link_counts is not None and api_total > 0 and actual_links == 0
        )
        has_new = (
            (api_total > prev_total)
            or (api_last is not None and (prev_last is None or api_last > prev_last))
            or missing_all_links
        )
        if not full and not has_new:
            continue

        start_date: str | None = None
        if not full and not missing_all_links and prev_last is not None:
            # Margen de 1 día para descarga incremental; si faltan posts se hace fallback completo
            start_date = (prev_last - timedelta(days=1)).strftime("%Y-%m-%d")
        tasks.append((tid, api_total, api_last, start_date))

    # Priorizar temas con actividad más reciente
    tasks.sort(
        key=lambda x: x[2] if x[2] is not None else pd.Timestamp.min.tz_localize("UTC"),
        reverse=True,
    )
    if limit_topics is not None:
        tasks = tasks[:limit_topics]
    return tasks


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Actualiza incrementalmente temas, posts y relaciones."
    )
    parser.add_argument(
        "--workers", type=int, default=8, help="Hilos concurrentes para consultar temas (default: 8)."
    )
    parser.add_argument(
        "--checkpoint-every",
        type=int,
        default=100,
        help="Guardar progreso en Parquet cada N temas (default: 100).",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Re-descarga todas las páginas de los temas seleccionados sin filtro startDate.",
    )
    parser.add_argument(
        "--topic-ids",
        type=str,
        default=None,
        help="Lista separada por comas de topic_id específicos a sincronizar.",
    )
    parser.add_argument(
        "--limit-topics",
        type=int,
        default=None,
        help="Limita la cantidad de temas a procesar en esta corrida (útil para pruebas).",
    )
    args = parser.parse_args()

    global BASE_URL
    BASE_URL = get_base_url()

    only_ids = (
        {int(x.strip()) for x in args.topic_ids.split(",") if x.strip()}
        if args.topic_ids
        else None
    )

    repaired = repair_existing_posts_timezone()
    if repaired:
        print(
            f"Normalizados a UTC real {repaired:,} timestamps en {RUTA_POSTS.name}.",
            flush=True,
        )

    print("Consultando catálogo GET /get_list_topic...", flush=True)
    catalog_df = fetch_catalog()
    synced_state = load_existing_sync_state()
    existing_topic_posts = load_existing_topic_posts()
    existing_link_counts = {tid: len(pids) for tid, pids in existing_topic_posts.items()}

    tasks = select_topics_to_sync(
        catalog_df,
        synced_state,
        full=args.full,
        only_topic_ids=only_ids,
        limit_topics=args.limit_topics,
        existing_link_counts=existing_link_counts if RUTA_POST_TEMA.exists() else None,
    )
    print(
        f"Catálogo: {len(catalog_df):,} temas | Pendientes/actualizados: {len(tasks):,}",
        flush=True,
    )

    if not tasks:
        if not RUTA_TEMAS.exists():
            empty_p, empty_l = normalize_posts([])
            merge_and_save(catalog_df, synced_state, empty_p, empty_l)
        print("Sin temas nuevos o actualizados. Todo al día.", flush=True)
        return 0

    pending_batches: list[tuple[int, list[dict]]] = []
    errors: list[tuple[int, str]] = []
    fallbacks = 0
    done = 0
    t0 = time.time()

    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = {
            pool.submit(
                fetch_topic_posts_with_fallback,
                tid,
                start_date=sdate,
                expected_total=api_total,
                existing_post_ids=existing_topic_posts.get(tid, set()),
            ): (
                tid,
                api_total,
                api_last,
            )
            for tid, api_total, api_last, sdate in tasks
        }
        for fut in as_completed(futures):
            tid, api_total, api_last = futures[fut]
            done += 1
            try:
                _, items, used_fallback = fut.result()
                if used_fallback:
                    fallbacks += 1
                pending_batches.append((tid, items))
                synced_state[tid] = (api_total, api_last, utc_now())
            except Exception as exc:
                errors.append((tid, str(exc)))
                print(f"[ERROR] topic_id={tid}: {exc}", file=sys.stderr, flush=True)

            if done % args.checkpoint_every == 0 or done == len(tasks):
                new_posts_df, new_links_df = normalize_posts(pending_batches)
                n_t, n_p, n_l = merge_and_save(
                    catalog_df, synced_state, new_posts_df, new_links_df
                )
                pending_batches.clear()
                elapsed = time.time() - t0
                print(
                    f"[{done}/{len(tasks)}] ({elapsed:.1f}s) -> "
                    f"temas={n_t:,}, posts={n_p:,}, post_tema={n_l:,}, "
                    f"fallbacks={fallbacks}, errores={len(errors)}",
                    flush=True,
                )

    if errors:
        print(
            f"Finalizado con {len(errors)} errores (re-ejecutar actualizar.py para reintentar).",
            file=sys.stderr,
            flush=True,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
