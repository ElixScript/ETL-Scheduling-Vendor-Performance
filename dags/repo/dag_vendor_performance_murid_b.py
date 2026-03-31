"""
DAG: vendor_performance_murid_b
Deskripsi: Pipeline ETL Vendor Performance dari AdventureWorks
           ke Data Warehouse schema dwh.
           Case 2 — Procurement & Vendor Performance

Filter     : ShipMethod IN ('CARGO TRANSPORT 5', 'OVERNIGHT J-FAST')
Pipeline   : check_connection → extract → transform → load
Source     : Purchasing, Production schema (AdventureWorks)
Target     : schema dwh → dwh.fact_vendor_performance
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator

# ──────────────────────────────────────────────
# Konstanta
# ──────────────────────────────────────────────
CONN_ID       = "adventure_works"   # sama seperti dag_sales_performance
TARGET_SCHEMA = "dwh"

default_args = {
    "owner": "murid_b",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


# ──────────────────────────────────────────────
# Helper
# ──────────────────────────────────────────────
def get_hook():
    return PostgresHook(postgres_conn_id=CONN_ID)


# ──────────────────────────────────────────────
# Task 1 — Check Connection
# ──────────────────────────────────────────────
def check_connection(**kwargs):
    """Verifikasi koneksi ke PostgreSQL adventure_works."""
    hook = get_hook()
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("SELECT version();")
    version = cursor.fetchone()
    print(f"[check_connection] Koneksi berhasil!")
    print(f"[check_connection] {version[0]}")

    cursor.close()
    conn.close()


# ──────────────────────────────────────────────
# Task 2 — Extract
# Source → dwh.stg_purchase_orders
# Filter : ShipMethod = 'CARGO TRANSPORT 5' atau 'OVERNIGHT J-FAST'
# ──────────────────────────────────────────────
def extract(**kwargs):
    """
    Ekstrak data Purchase Order dari AdventureWorks.
    JOIN: PurchaseOrderHeader → PurchaseOrderDetail → ShipMethod → Product
    Filter: hanya ShipMethod CARGO TRANSPORT 5 & OVERNIGHT J-FAST
    Hasil disimpan ke dwh.stg_purchase_orders (1 baris per PO detail)
    """
    hook = get_hook()
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        # ── Setup schema (sudah ada dari Day 30, tapi aman dibuat ulang) ──
        cursor.execute(f'CREATE SCHEMA IF NOT EXISTS "{TARGET_SCHEMA}";')

        # ── Buat tabel staging jika belum ada ────────────────────────────
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS "{TARGET_SCHEMA}"."stg_purchase_orders" (
                "PurchaseOrderID"       INT,
                "PurchaseOrderDetailID" INT,
                "VendorID"              INT,
                "ShipMethodName"        VARCHAR(50),
                "OrderDate"             DATE,
                "ShipDate"              DATE,
                "DueDate"               DATE,
                "ProductID"             INT,
                "OrderQty"              INT,
                "UnitPrice"             NUMERIC(10, 2),
                "StandardCost"          NUMERIC(10, 2)
            );
        """)

        # ── Truncate sebelum load (Full Refresh Pattern) ──────────────────
        cursor.execute(f'TRUNCATE TABLE "{TARGET_SCHEMA}"."stg_purchase_orders";')

        # ── Extract: Purchase Orders dengan filter ShipMethod ─────────────
        # JOIN 4 tabel: PurchaseOrderHeader → PurchaseOrderDetail
        #               → ShipMethod → Product
        cursor.execute(f"""
            INSERT INTO "{TARGET_SCHEMA}"."stg_purchase_orders" (
                "PurchaseOrderID",
                "PurchaseOrderDetailID",
                "VendorID",
                "ShipMethodName",
                "OrderDate",
                "ShipDate",
                "DueDate",
                "ProductID",
                "OrderQty",
                "UnitPrice",
                "StandardCost"
            )
            SELECT
                poh."PurchaseOrderID",
                pod."PurchaseOrderDetailID",
                poh."VendorID",
                sm."Name"             AS "ShipMethodName",
                poh."OrderDate",
                poh."ShipDate",
                pod."DueDate",
                pod."ProductID",
                pod."OrderQty",
                pod."UnitPrice",
                p."StandardCost"
            FROM "Purchasing"."PurchaseOrderHeader" AS poh
            INNER JOIN "Purchasing"."PurchaseOrderDetail" AS pod
                ON poh."PurchaseOrderID" = pod."PurchaseOrderID"
            INNER JOIN "Purchasing"."ShipMethod" AS sm
                ON poh."ShipMethodID" = sm."ShipMethodID"
            INNER JOIN "Production"."Product" AS p
                ON pod."ProductID" = p."ProductID"
            WHERE sm."Name" IN ('CARGO TRANSPORT 5', 'OVERNIGHT J-FAST');
        """)

        conn.commit()

        # Verifikasi jumlah baris
        cursor.execute(f'SELECT COUNT(*) FROM "{TARGET_SCHEMA}"."stg_purchase_orders";')
        total = cursor.fetchone()[0]
        print(f"[extract] stg_purchase_orders berhasil di-load: {total} baris.")

    except Exception as e:
        conn.rollback()
        print(f"[extract] ERROR: {e}")
        raise

    finally:
        cursor.close()
        conn.close()


# ──────────────────────────────────────────────
# Task 3 — Transform
# stg_purchase_orders → dwh.trf_vendor_summary
# Hitung: OnTimeRate, AvgLeadTimeDays, AvgPriceVariance, VendorScore
# ──────────────────────────────────────────────
def transform(**kwargs):
    """
    Agregasi per vendor dan hitung metrics:
      - TotalOrders      : COUNT semua PO detail
      - OnTimeOrders     : COUNT PO di mana ShipDate <= DueDate
      - OnTimeRate       : OnTimeOrders / TotalOrders * 100
      - AvgLeadTimeDays  : AVG(ShipDate - OrderDate) dalam hari
      - AvgPriceVariance : AVG(UnitPrice - StandardCost)
      - VendorScore      : (OnTimeRate * 0.6) + ((100 - ABS(AvgPriceVariance)) * 0.4)

    PENTING: WHERE ShipDate IS NOT NULL untuk exclude PO yang belum dikirim
    Hasil disimpan ke dwh.trf_vendor_summary (1 baris per vendor)
    """
    hook = get_hook()
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        # ── Buat tabel transform jika belum ada ───────────────────────────
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS "{TARGET_SCHEMA}"."trf_vendor_summary" (
                "VendorID"          INT,
                "VendorName"        VARCHAR(255),
                "CreditRating"      SMALLINT,
                "TotalOrders"       INT,
                "OnTimeOrders"      INT,
                "OnTimeRate"        NUMERIC(5, 2),
                "AvgLeadTimeDays"   NUMERIC(5, 1),
                "AvgPriceVariance"  NUMERIC(10, 2),
                "VendorScore"       NUMERIC(5, 2)
            );
        """)

        cursor.execute(f'TRUNCATE TABLE "{TARGET_SCHEMA}"."trf_vendor_summary";')

        # ── Transform: Agregasi + Kalkulasi per Vendor ────────────────────
        # JOIN stg_purchase_orders ke tabel Vendor untuk ambil nama & credit rating
        # WHERE ShipDate IS NOT NULL → exclude PO yang belum dikirim
        cursor.execute(f"""
            INSERT INTO "{TARGET_SCHEMA}"."trf_vendor_summary" (
                "VendorID",
                "VendorName",
                "CreditRating",
                "TotalOrders",
                "OnTimeOrders",
                "OnTimeRate",
                "AvgLeadTimeDays",
                "AvgPriceVariance",
                "VendorScore"
            )
            SELECT
                s."VendorID",
                v."Name"                                                AS "VendorName",
                v."CreditRating",

                -- Total semua PO yang sudah dikirim (ShipDate IS NOT NULL)
                COUNT(*)                                                AS "TotalOrders",

                -- OnTime: ShipDate <= DueDate
                SUM(CASE WHEN s."ShipDate" <= s."DueDate" THEN 1 ELSE 0 END)
                                                                        AS "OnTimeOrders",

                -- OnTimeRate = OnTimeOrders / TotalOrders * 100
                ROUND(
                    SUM(CASE WHEN s."ShipDate" <= s."DueDate" THEN 1 ELSE 0 END)::NUMERIC
                    / COUNT(*) * 100
                , 2)                                                    AS "OnTimeRate",

                -- AvgLeadTimeDays = rata-rata (ShipDate - OrderDate) dalam hari
                ROUND(
                    AVG(s."ShipDate"::DATE - s."OrderDate"::DATE)
                , 1)                                                    AS "AvgLeadTimeDays",

                -- AvgPriceVariance = rata-rata (UnitPrice - StandardCost)
                ROUND(
                    AVG(s."UnitPrice" - s."StandardCost")
                , 2)                                                    AS "AvgPriceVariance",

                -- VendorScore = (OnTimeRate * 0.6) + ((100 - ABS(AvgPriceVariance)) * 0.4)
                ROUND(
                    (
                        SUM(CASE WHEN s."ShipDate" <= s."DueDate" THEN 1 ELSE 0 END)::NUMERIC
                        / COUNT(*) * 100 * 0.6
                    )
                    +
                    (
                        (100 - ABS(AVG(s."UnitPrice" - s."StandardCost"))) * 0.4
                    )
                , 2)                                                    AS "VendorScore"

            FROM "{TARGET_SCHEMA}"."stg_purchase_orders" AS s
            INNER JOIN "Purchasing"."Vendor" AS v
                ON s."VendorID" = v."BusinessEntityID"

            -- Exclude PO yang belum dikirim (ShipDate NULL)
            WHERE s."ShipDate" IS NOT NULL

            GROUP BY
                s."VendorID",
                v."Name",
                v."CreditRating";
        """)

        conn.commit()

        cursor.execute(f'SELECT COUNT(*) FROM "{TARGET_SCHEMA}"."trf_vendor_summary";')
        total = cursor.fetchone()[0]
        print(f"[transform] trf_vendor_summary berhasil dibuat: {total} vendor.")

    except Exception as e:
        conn.rollback()
        print(f"[transform] ERROR: {e}")
        raise

    finally:
        cursor.close()
        conn.close()


# ──────────────────────────────────────────────
# Task 4 — Load
# trf_vendor_summary → dwh.fact_vendor_performance
# Tambah LoadTimestamp sebagai audit trail
# ──────────────────────────────────────────────
def load(**kwargs):
    """
    Load data final ke dwh.fact_vendor_performance.
    Tambahkan LoadTimestamp untuk audit trail.
    Grain: 1 baris per VendorID
    """
    hook = get_hook()
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        # ── Buat tabel fact jika belum ada ────────────────────────────────
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS "{TARGET_SCHEMA}"."fact_vendor_performance" (
                "VendorID"          INT             NOT NULL,
                "VendorName"        VARCHAR(255),
                "CreditRating"      SMALLINT,
                "TotalOrders"       INT,
                "OnTimeOrders"      INT,
                "OnTimeRate"        NUMERIC(5, 2),
                "AvgLeadTimeDays"   NUMERIC(5, 1),
                "AvgPriceVariance"  NUMERIC(10, 2),
                "VendorScore"       NUMERIC(5, 2),
                "LoadTimestamp"     TIMESTAMP       DEFAULT NOW(),
                PRIMARY KEY ("VendorID")
            );
        """)

        cursor.execute(f'TRUNCATE TABLE "{TARGET_SCHEMA}"."fact_vendor_performance";')

        # ── Load dari trf ke fact, tambah LoadTimestamp ───────────────────
        cursor.execute(f"""
            INSERT INTO "{TARGET_SCHEMA}"."fact_vendor_performance" (
                "VendorID",
                "VendorName",
                "CreditRating",
                "TotalOrders",
                "OnTimeOrders",
                "OnTimeRate",
                "AvgLeadTimeDays",
                "AvgPriceVariance",
                "VendorScore",
                "LoadTimestamp"
            )
            SELECT
                "VendorID",
                "VendorName",
                "CreditRating",
                "TotalOrders",
                "OnTimeOrders",
                "OnTimeRate",
                "AvgLeadTimeDays",
                "AvgPriceVariance",
                "VendorScore",
                NOW()
            FROM "{TARGET_SCHEMA}"."trf_vendor_summary";
        """)

        # Verifikasi jumlah baris
        cursor.execute(f'SELECT COUNT(*) FROM "{TARGET_SCHEMA}"."fact_vendor_performance";')
        total_rows = cursor.fetchone()[0]

        conn.commit()
        print(f"[load] Berhasil memuat {total_rows} vendor ke {TARGET_SCHEMA}.fact_vendor_performance.")

    except Exception as e:
        conn.rollback()
        print(f"[load] ERROR: {e}")
        raise

    finally:
        cursor.close()
        conn.close()


# ──────────────────────────────────────────────
# DAG Definition
# ──────────────────────────────────────────────
with DAG(
    dag_id="vendor_performance_murid_b",
    default_args=default_args,
    description="ETL Vendor Performance AdventureWorks → dwh.fact_vendor_performance",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["postgres", "adventure_works", "etl", "vendor", "case2"],
) as dag:

    task_check_connection = PythonOperator(
        task_id="check_connection",
        python_callable=check_connection,
    )

    task_extract = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    task_transform = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    task_load = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    # Pipeline: check_connection → extract → transform → load
    task_check_connection >> task_extract >> task_transform >> task_load
