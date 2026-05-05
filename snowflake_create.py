from sqlalchemy import create_engine, text

engine = create_engine("postgresql+psycopg2://evgenijdmitriev@localhost/clothing_dw")

with engine.connect() as conn:
    # === Измерения времени (нормализованная иерархия: год → полугодие → квартал → месяц) ===

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_year (
        year_id INTEGER PRIMARY KEY,
        year INTEGER
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_half_year (
        half_year_id INTEGER PRIMARY KEY,
        half_year INTEGER,
        year_id INTEGER REFERENCES dim_year(year_id)
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_quarter (
        quarter_id INTEGER PRIMARY KEY,
        quarter INTEGER,
        half_year_id INTEGER REFERENCES dim_half_year(half_year_id)
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_month (
        month_id INTEGER PRIMARY KEY,
        month INTEGER,
        quarter_id INTEGER REFERENCES dim_quarter(quarter_id)
    )"""))

    # === Сезон (нормализованная иерархия: сезонный год → сезон) ===

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_season_year (
        season_year_id INTEGER PRIMARY KEY,
        season_year INTEGER
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_season (
        season_id INTEGER PRIMARY KEY,
        season TEXT,
        season_year_id INTEGER REFERENCES dim_season_year(season_year_id)
    )"""))

    # === Измерения продукта (категория → подкатегория → товар) ===

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_category (
        category_id INTEGER PRIMARY KEY,
        category TEXT
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_subcategory (
        subcategory_id INTEGER PRIMARY KEY,
        subcategory TEXT,
        category_id INTEGER REFERENCES dim_category(category_id)
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_product (
        product_id INTEGER PRIMARY KEY,
        product_name TEXT,
        subcategory_id INTEGER REFERENCES dim_subcategory(subcategory_id)
    )"""))

    # === Измерения агента (агентство → агент) ===

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_agency (
        agency_id INTEGER PRIMARY KEY,
        agency_name TEXT
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_agent (
        agent_id INTEGER PRIMARY KEY,
        agent_name TEXT,
        agency_id INTEGER REFERENCES dim_agency(agency_id)
    )"""))

    # === Измерения филиала (география: регион → округ; клиент: группа → клиент) ===

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_region (
        region_id INTEGER PRIMARY KEY,
        region TEXT
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_district (
        district_id INTEGER PRIMARY KEY,
        district TEXT,
        region_id INTEGER REFERENCES dim_region(region_id)
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_client_group (
        client_group_id INTEGER PRIMARY KEY,
        client_group TEXT
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_client (
        client_id INTEGER PRIMARY KEY,
        client_name TEXT,
        client_group_id INTEGER REFERENCES dim_client_group(client_group_id)
    )"""))

    conn.execute(text("""
    CREATE TABLE IF NOT EXISTS dim_branch (
        branch_id INTEGER PRIMARY KEY,
        branch_name TEXT,
        client_id INTEGER REFERENCES dim_client(client_id),
        district_id INTEGER REFERENCES dim_district(district_id)
    )"""))

    # === Таблица фактов ===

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

print("Таблицы схемы «снежинка» созданы")