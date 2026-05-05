from prefect import flow, task
from sqlalchemy import create_engine, text
import pandas as pd
import random
import math
from datetime import date, timedelta
from faker import Faker

fake = Faker("ru_RU")
random.seed(42)

ENGINE_URL = "postgresql+psycopg2://evgenijdmitriev@localhost/clothing_dw"


# ───────────────────────────── helpers ─────────────────────────────

@task
def get_engine():
    return create_engine(ENGINE_URL)


@task
def create_schema(engine):
    # Recreate all tables
    with engine.connect() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_year (
                year_id INTEGER PRIMARY KEY, year INTEGER
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_half_year (
                half_year_id INTEGER PRIMARY KEY, half_year INTEGER,
                year_id INTEGER REFERENCES dim_year(year_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_quarter (
                quarter_id INTEGER PRIMARY KEY, quarter INTEGER,
                half_year_id INTEGER REFERENCES dim_half_year(half_year_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_month (
                month_id INTEGER PRIMARY KEY, month INTEGER,
                quarter_id INTEGER REFERENCES dim_quarter(quarter_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_season_year (
                season_year_id INTEGER PRIMARY KEY, season_year INTEGER
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_season (
                season_id INTEGER PRIMARY KEY, season TEXT,
                season_year_id INTEGER REFERENCES dim_season_year(season_year_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_category (
                category_id INTEGER PRIMARY KEY, category TEXT
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_subcategory (
                subcategory_id INTEGER PRIMARY KEY, subcategory TEXT,
                category_id INTEGER REFERENCES dim_category(category_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_product (
                product_id INTEGER PRIMARY KEY, product_name TEXT,
                subcategory_id INTEGER REFERENCES dim_subcategory(subcategory_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_agency (
                agency_id INTEGER PRIMARY KEY, agency_name TEXT
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_agent (
                agent_id INTEGER PRIMARY KEY, agent_name TEXT,
                agency_id INTEGER REFERENCES dim_agency(agency_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_region (
                region_id INTEGER PRIMARY KEY, region TEXT
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_district (
                district_id INTEGER PRIMARY KEY, district TEXT,
                region_id INTEGER REFERENCES dim_region(region_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_client_group (
                client_group_id INTEGER PRIMARY KEY, client_group TEXT
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_client (
                client_id INTEGER PRIMARY KEY, client_name TEXT,
                client_group_id INTEGER REFERENCES dim_client_group(client_group_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS dim_branch (
                branch_id INTEGER PRIMARY KEY, branch_name TEXT,
                client_id INTEGER REFERENCES dim_client(client_id),
                district_id INTEGER REFERENCES dim_district(district_id)
            )"""))
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS fact_sale (
                sale_id INTEGER PRIMARY KEY,
                time_id INTEGER REFERENCES dim_month(month_id),
                season_id INTEGER REFERENCES dim_season(season_id),
                product_id INTEGER REFERENCES dim_product(product_id),
                agent_id INTEGER REFERENCES dim_agent(agent_id),
                branch_id INTEGER REFERENCES dim_branch(branch_id),
                quantity INTEGER,
                sale_amount NUMERIC,
                discount_amount NUMERIC,
                delivery_days NUMERIC
            )"""))
        conn.commit()


# ──────────────────── ИЗМЕРЕНИЯ ВРЕМЕНИ ────────────────────

@task
def extract_dim_year():
    return pd.DataFrame(
        {"year_id": [2022, 2023, 2024], "year": [2022, 2023, 2024]}
    )


@task
def extract_dim_half_year(dim_year: pd.DataFrame):
    rows = []
    hid = 1
    for _, yr in dim_year.iterrows():
        for h in (1, 2):
            rows.append({"half_year_id": hid, "half_year": h, "year_id": yr["year_id"]})
            hid += 1
    return pd.DataFrame(rows)


@task
def extract_dim_quarter(dim_half_year: pd.DataFrame):
    rows = []
    qid = 1
    for _, hy in dim_half_year.iterrows():
        quarters = [1, 2] if hy["half_year"] == 1 else [3, 4]
        for q in quarters:
            rows.append(
                {"quarter_id": qid, "quarter": q, "half_year_id": hy["half_year_id"]}
            )
            qid += 1
    return pd.DataFrame(rows)


@task
def extract_dim_month(dim_quarter: pd.DataFrame):
    rows = []
    mid = 1
    quarter_months = {1: [1, 2, 3], 2: [4, 5, 6], 3: [7, 8, 9], 4: [10, 11, 12]}
    for _, q in dim_quarter.iterrows():
        for m in quarter_months[q["quarter"]]:
            rows.append({"month_id": mid, "month": m, "quarter_id": q["quarter_id"]})
            mid += 1
    return pd.DataFrame(rows)


@task
def build_month_lookup(dim_quarter: pd.DataFrame, dim_half_year: pd.DataFrame, dim_year: pd.DataFrame) -> dict:
    qh = dim_quarter.merge(dim_half_year, on="half_year_id")
    qhy = qh.merge(dim_year, on="year_id")
    quarter_months = {1: [1, 2, 3], 2: [4, 5, 6], 3: [7, 8, 9], 4: [10, 11, 12]}
    lookup = {}
    mid = 1
    for _, row in qhy.iterrows():
        for m in quarter_months[row["quarter"]]:
            lookup[(row["year"], m)] = mid
            mid += 1
    return lookup


# ──────────────────── СЕЗОН ────────────────────

@task
def extract_dim_season_year():
    return pd.DataFrame(
        {"season_year_id": [2021, 2022, 2023, 2024], "season_year": [2021, 2022, 2023, 2024]}
    )


@task
def extract_dim_season(dim_season_year: pd.DataFrame):
    rows = []
    sid = 1
    for _, sy in dim_season_year.iterrows():
        # Осень-Зима для всех сезоновых лет (сент-декабрь каждого года)
        rows.append({"season_id": sid, "season": "Осень-Зима", "season_year_id": sy["season_year_id"]})
        sid += 1
        # Весна-Лето для 2022+ (янв-авг каждого года)
        if sy["season_year"] >= 2022:
            rows.append({"season_id": sid, "season": "Весна-Лето", "season_year_id": sy["season_year_id"]})
            sid += 1
    return pd.DataFrame(rows)


@task
def build_season_lookup(dim_season: pd.DataFrame, dim_season_year: pd.DataFrame) -> dict:
    merged = dim_season.merge(dim_season_year, on="season_year_id")
    return {
        (row["season"], row["season_year"]): row["season_id"]
        for _, row in merged.iterrows()
    }


# ──────────────────── ПРОДУКТ ────────────────────

@task
def extract_dim_category():
    return pd.DataFrame({
        "category_id": [1, 2, 3],
        "category": ["Верхняя одежда", "Повседневная", "Деловая"],
    })


@task
def extract_dim_subcategory(dim_category: pd.DataFrame):
    subcats = {
        "Верхняя одежда": ["Пальто", "Куртка", "Пуховик"],
        "Повседневная": ["Джинсы", "Футболка", "Свитер"],
        "Деловая": ["Костюм", "Блуза", "Брюки"],
    }
    rows = []
    sid = 1
    for _, cat in dim_category.iterrows():
        for name in subcats[cat["category"]]:
            rows.append({"subcategory_id": sid, "subcategory": name, "category_id": cat["category_id"]})
            sid += 1
    return pd.DataFrame(rows)


@task
def extract_dim_product(dim_subcategory: pd.DataFrame):
    rows = []
    pid = 1
    for _, sub in dim_subcategory.iterrows():
        rows.append({"product_id": pid, "product_name": sub["subcategory"], "subcategory_id": sub["subcategory_id"]})
        pid += 1
    return pd.DataFrame(rows)


# ──────────────────── АГЕНТ ────────────────────

@task
def extract_dim_agency():
    return pd.DataFrame({
        "agency_id": [1, 2, 3],
        "agency_name": ["Агентство Север", "Агентство Юг", "Агентство Центр"],
    })


@task
def extract_dim_agent(dim_agency: pd.DataFrame):
    random.seed(42)
    rows = []
    for i in range(1, 10):
        agency = dim_agency.iloc[(i - 1) % len(dim_agency)]
        rows.append({"agent_id": i, "agent_name": fake.name(), "agency_id": int(agency["agency_id"])})
    return pd.DataFrame(rows)


# ──────────────────── ФИЛИАЛ (география + клиент) ────────────────────

@task
def extract_dim_region():
    return pd.DataFrame({
        "region_id": [1, 2, 3],
        "region": ["Московская область", "Ленинградская область", "Новосибирская область"],
    })


@task
def extract_dim_district(dim_region: pd.DataFrame):
    districts_map = {
        "Московская область": ["Центральный", "Северный", "Южный"],
        "Ленинградская область": ["Петроградский", "Выборгский"],
        "Новосибирская область": ["Заельцовский", "Советский"],
    }
    rows = []
    did = 1
    for _, reg in dim_region.iterrows():
        for d in districts_map[reg["region"]]:
            rows.append({"district_id": did, "district": d, "region_id": reg["region_id"]})
            did += 1
    return pd.DataFrame(rows)


@task
def extract_dim_client_group():
    return pd.DataFrame({"client_group_id": [1, 2], "client_group": ["Крупные", "Средние"]})


@task
def extract_dim_client(dim_client_group: pd.DataFrame):
    clients = [("Сеть Модный", "Крупные"), ("Сеть Стиль", "Средние"), ("Сеть Одежда", "Средние")]
    rows = []
    cid = 1
    for name, group in clients:
        gid = int(dim_client_group.loc[dim_client_group["client_group"] == group, "client_group_id"].iloc[0])
        rows.append({"client_id": cid, "client_name": name, "client_group_id": gid})
        cid += 1
    return pd.DataFrame(rows)


@task
def extract_dim_branch(dim_client: pd.DataFrame, dim_district: pd.DataFrame):
    rows = []
    bid = 1
    for _, dist in dim_district.iterrows():
        for _, cli in dim_client.iterrows():
            rows.append({
                "branch_id": bid,
                "branch_name": f"Магазин {bid}",
                "client_id": cli["client_id"],
                "district_id": dist["district_id"],
            })
            bid += 1
    return pd.DataFrame(rows)


# ──────────────────── ФАКТЫ ────────────────────

@task
def extract_fact_sale(
    month_lookup: dict,
    season_lookup: dict,
    dim_product: pd.DataFrame,
    dim_agent: pd.DataFrame,
    dim_branch: pd.DataFrame,
):
    random.seed(42)
    dates = []
    d = date(2022, 1, 1)
    while d <= date(2024, 12, 31):
        dates.append(d)
        d += timedelta(days=1)

    facts = []
    for i in range(1, 2001):
        d = random.choice(dates)
        month = d.month
        year = d.year

        time_id = month_lookup[(year, month)]

        if month in (9, 10, 11, 12, 1, 2):
            season = "Осень-Зима"
            syear = year if month >= 9 else year - 1
        else:
            season = "Весна-Лето"
            syear = year
        season_id = season_lookup[(season, syear)]

        p = dim_product.sample(1, random_state=random.randint(0, 99999)).iloc[0]
        a = dim_agent.sample(1, random_state=random.randint(0, 99999)).iloc[0]
        b = dim_branch.sample(1, random_state=random.randint(0, 99999)).iloc[0]

        qty = random.randint(1, 50)
        price = random.uniform(500, 5000)
        discount = math.ceil(price * random.uniform(0, 0.3))
        delivery = random.randint(1, 14)

        facts.append({
            "sale_id": i,
            "time_id": time_id,
            "season_id": season_id,
            "product_id": int(p["product_id"]),
            "agent_id": int(a["agent_id"]),
            "branch_id": int(b["branch_id"]),
            "quantity": qty,
            "sale_amount": math.ceil(qty * (price - discount)),
            "discount_amount": discount,
            "delivery_days": delivery,
        })
    return pd.DataFrame(facts)


# ──────────────────── ЗАГРУЗКА ────────────────────

@task
def load_table(df: pd.DataFrame, table_name: str, engine):
    """INSERT ... ON CONFLICT DO UPDATE — upsert по первичному ключу."""
    cols = list(df.columns)
    pk = cols[0]  # первая колонка всегда PK
    non_pk = [c for c in cols if c != pk]
    col_list = ", ".join(cols)
    placeholders = ", ".join(f":{c}" for c in cols)
    update_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in non_pk)
    stmt = text(
        f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT ({pk}) DO UPDATE SET {update_clause}"
    )
    with engine.begin() as conn:
        for _, row in df.iterrows():
            conn.execute(stmt, row.to_dict())
    print(f"  ✓ {table_name}: {len(df)} строк")


# ──────────────────── ОСНОВНОЙ ПОТОК ────────────────────

@flow(name="Snowflake ETL")
def snowflake_etl():
    engine = get_engine()
    create_schema(engine)

    # ── Время ──
    dim_year = extract_dim_year()
    dim_half_year = extract_dim_half_year(dim_year)
    dim_quarter = extract_dim_quarter(dim_half_year)
    dim_month = extract_dim_month(dim_quarter)
    month_lookup = build_month_lookup(dim_quarter, dim_half_year, dim_year)

    # ── Сезон ──
    dim_season_year = extract_dim_season_year()
    dim_season = extract_dim_season(dim_season_year)
    season_lookup = build_season_lookup(dim_season, dim_season_year)

    # ── Продукт ──
    dim_category = extract_dim_category()
    dim_subcategory = extract_dim_subcategory(dim_category)
    dim_product = extract_dim_product(dim_subcategory)

    # ── Агент ──
    dim_agency = extract_dim_agency()
    dim_agent = extract_dim_agent(dim_agency)

    # ── Филиал ──
    dim_region = extract_dim_region()
    dim_district = extract_dim_district(dim_region)
    dim_client_group = extract_dim_client_group()
    dim_client = extract_dim_client(dim_client_group)
    dim_branch = extract_dim_branch(dim_client, dim_district)

    # ── Загрузка измерений (порядок важен из-за FK) ──
    load_table(dim_year, "dim_year", engine)
    load_table(dim_half_year, "dim_half_year", engine)
    load_table(dim_quarter, "dim_quarter", engine)
    load_table(dim_month, "dim_month", engine)

    load_table(dim_season_year, "dim_season_year", engine)
    load_table(dim_season, "dim_season", engine)

    load_table(dim_category, "dim_category", engine)
    load_table(dim_subcategory, "dim_subcategory", engine)
    load_table(dim_product, "dim_product", engine)

    load_table(dim_agency, "dim_agency", engine)
    load_table(dim_agent, "dim_agent", engine)

    load_table(dim_region, "dim_region", engine)
    load_table(dim_district, "dim_district", engine)
    load_table(dim_client_group, "dim_client_group", engine)
    load_table(dim_client, "dim_client", engine)
    load_table(dim_branch, "dim_branch", engine)

    # ── Факты ──
    fact_sale = extract_fact_sale(
        month_lookup, season_lookup, dim_product, dim_agent, dim_branch
    )
    load_table(fact_sale, "fact_sale", engine)

    print("\nСнежинка загружена!")


if __name__ == "__main__":
    snowflake_etl()