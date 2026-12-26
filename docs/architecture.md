# Architecture

1. HR CSV files arrive in a Unity Catalog Volume.
2. Auto Loader incrementally loads files into Bronze.
3. Lakeflow clean stream removes invalid employees and masks email.
4. AUTO CDC SCD Type 1 keeps one current row per employee.
5. Gold materialized views report department, location, status, and salary band.
6. A validation Notebook reconciles Bronze, Silver, and Gold.
7. Databricks Job runs Pipeline first and validation second.

Verified final counts: Bronze 10,350; Silver 10,027; invalid Silver 0.
