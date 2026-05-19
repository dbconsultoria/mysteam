"""
check_mysql_binlog.py
Verifica se o MySQL está configurado corretamente para o Debezium (CDC).
Rode antes de registrar o conector Debezium.

Uso:
    python scripts/check_mysql_binlog.py
"""

import mysql.connector

conn = mysql.connector.connect(
    host="localhost",
    port=3306,
    user="myusr",
    password="mypswd",
    database="mydb"
)
cursor = conn.cursor()

print("\n=== Verificação do MySQL para CDC (Debezium) ===\n")

checks = [
    ("SHOW VARIABLES LIKE 'log_bin'",         "log_bin",         "ON",  "Binlog habilitado"),
    ("SHOW VARIABLES LIKE 'binlog_format'",   "binlog_format",   "ROW", "Formato ROW"),
    ("SHOW VARIABLES LIKE 'binlog_row_image'","binlog_row_image", "FULL","Row image FULL"),
]

all_ok = True
for query, var, expected, label in checks:
    cursor.execute(query)
    row = cursor.fetchone()
    value = row[1] if row else "NÃO ENCONTRADO"
    status = "✅" if value.upper() == expected.upper() else "❌"
    if value.upper() != expected.upper():
        all_ok = False
    print(f"{status} {label}: {value} (esperado: {expected})")

print()
if all_ok:
    print("✅ MySQL pronto para CDC! Pode registrar o conector Debezium.")
else:
    print("❌ MySQL precisa de ajustes. Adicione ao seu my.cnf:")
    print("   [mysqld]")
    print("   log_bin = ON")
    print("   binlog_format = ROW")
    print("   binlog_row_image = FULL")

cursor.close()
conn.close()
