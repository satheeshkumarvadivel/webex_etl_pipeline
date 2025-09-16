# postgres_db.py
import psycopg

class PostgresDB:
    def __init__(self, dbname, user, password, host='localhost', port=50074):
        self.conn = psycopg.connect(
            dbname=dbname, user=user, password=password,
            host=host, port=port
        )
        self.conn.autocommit = True

    def insert(self, table, data: dict):
        cols = ', '.join(data.keys())
        placeholders = ', '.join(['%s'] * len(data))
        values = tuple(data.values())
        sql = f"INSERT INTO {table} ({cols}) VALUES ({placeholders})"
        with self.conn.cursor() as cur:
            cur.execute(sql, values)

    def update(self, table, data: dict, where: dict):
        set_clause = ', '.join([f"{k}=%s" for k in data.keys()])
        where_clause = ' AND '.join([f"{k}=%s" for k in where.keys()])
        values = tuple(data.values()) + tuple(where.values())
        sql = f"UPDATE {table} SET {set_clause} WHERE {where_clause}"
        with self.conn.cursor() as cur:
            cur.execute(sql, values)

    def delete(self, table, where: dict):
        where_clause = ' AND '.join([f"{k}=%s" for k in where.keys()])
        values = tuple(where.values())
        sql = f"DELETE FROM {table} WHERE {where_clause}"
        with self.conn.cursor() as cur:
            cur.execute(sql, values)

    def select(self, table, where: dict = None, columns: list = None, limit: int = None):
        col_clause = ', '.join(columns) if columns else '*'
        sql = f"SELECT {col_clause} FROM {table}"
        values = ()
        if where:
            where_clause = ' AND '.join([f"{k}=%s" for k in where.keys()])
            sql += f' WHERE {where_clause}'
            values = tuple(where.values())
        if limit:
            sql += f' LIMIT {limit}'
        with self.conn.cursor() as cur:
            cur.execute(sql, values)
            colnames = [desc[0] for desc in cur.description]
            rows = cur.fetchall()
            result = [dict(zip(colnames, row)) for row in rows]
            return result

    def close(self):
        if self.conn:
            self.conn.close()

    # Context manager support
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
