# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Project config
# MAGIC
# MAGIC **Every other notebook starts with `%run ./00_config`**, which runs this notebook first and makes its
# MAGIC variables available. Changing a name here changes it everywhere: that is how one project can move from
# MAGIC Databricks Free Edition to a company workspace by editing a single file.
# MAGIC
# MAGIC ### Concepts in this notebook
# MAGIC | Concept | Meaning |
# MAGIC |---|---|
# MAGIC | **Unity Catalog (UC)** | Databricks' governance layer. Every table has a 3-part name: `catalog.schema.table`. |
# MAGIC | **Catalog** | Top-level container, usually one per project, team or environment (dev / prod). |
# MAGIC | **Schema** (also called database) | A folder of tables, views, volumes, functions inside a catalog. |
# MAGIC | **`spark`** | The ready-made SparkSession in every notebook: your door to the compute engine. `spark.sql("...")` runs SQL from Python. |
# MAGIC
# MAGIC Our layout imitates the assignment PDF:
# MAGIC
# MAGIC | PDF | Our Free Edition version | Rule |
# MAGIC |---|---|---|
# MAGIC | `partner_demo_catalog.default` (source data) | `marketing_accel.source` | **read-only** after Step 1 |
# MAGIC | `accelerators.<industry>` (your schema) | `marketing_accel.marketing` | everything you build goes here |

# COMMAND ----------

# ---- Names you may change ---------------------------------------------------
CATALOG_PREFERRED = "marketing_accel"   # we try to create this catalog
SOURCE_SCHEMA     = "source"            # stands in for partner_demo_catalog.default
WORK_SCHEMA       = "marketing"         # stands in for accelerators.<industry>

# Foundation Model endpoint used by ai_query() in Steps 5–6.
# Check the exact name in the left sidebar: Serving -> look for a "databricks-..." chat model.
LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"

CLIENT_NAME = "Northwind Outfitters (demo)"   # white-label name shown in the app; fictional
SEED        = 42                              # makes the synthetic data identical on every run

# When this runs inside a Job (Step 10), the job passes `catalog` as a parameter: dev and prod can then use
# different catalogs with the SAME code. Run by hand, there is no parameter and the default above is used.
try:
    CATALOG_PREFERRED = dbutils.widgets.get("catalog").strip() or CATALOG_PREFERRED
except Exception:
    pass

# COMMAND ----------

# MAGIC %md
# MAGIC ### Pick the catalog
# MAGIC Free Edition normally lets you create your own catalog. If it does not (or a company workspace forbids it),
# MAGIC we fall back to the catalog the workspace already gave you (`current_catalog()`, usually `workspace`).
# MAGIC `IF NOT EXISTS` makes every statement **idempotent**: running it twice does no harm. Data engineers write
# MAGIC everything this way so jobs can be re-run safely.

# COMMAND ----------

def _resolve_catalog(preferred: str) -> str:
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {preferred}")
        return preferred
    except Exception as e:  # no permission, or a managed location is required
        fallback = spark.sql("SELECT current_catalog()").first()[0]
        print(f"⚠️  Could not create catalog '{preferred}' ({type(e).__name__}). Using '{fallback}' instead.")
        return fallback

CATALOG = _resolve_catalog(CATALOG_PREFERRED)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SOURCE_SCHEMA} COMMENT 'Synthetic source data (read-only). Mimics partner_demo_catalog.default.'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{WORK_SCHEMA} COMMENT 'Working schema for the Marketing Campaign Intelligence accelerator.'")

SRC  = f"{CATALOG}.{SOURCE_SCHEMA}"   # e.g. marketing_accel.source
WORK = f"{CATALOG}.{WORK_SCHEMA}"     # e.g. marketing_accel.marketing

print(f"✅ Config loaded  | source = {SRC}  | work = {WORK}  | LLM = {LLM_ENDPOINT}")
