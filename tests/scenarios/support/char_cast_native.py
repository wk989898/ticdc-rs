"""Shared CHAR-index fixture for the unmodified Go MQ/storage consumers."""
from control_test import sql

def create(db):
    sql(f'''CREATE TABLE {db}.char_cast(id INT PRIMARY KEY,s VARCHAR(30) COLLATE utf8mb4_bin,j JSON,
      UNIQUE KEY latin ((CAST(s AS CHAR(30) CHARACTER SET latin1))),
      UNIQUE KEY comparison ((CAST(s AS CHAR(30) CHARACTER SET latin1)='A')),
      KEY unicode_json ((CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$.k')) AS CHAR(30))))) COLLATE utf8mb4_bin;
      ALTER TABLE {db}.char_cast ADD COLUMN tail ENUM('a','b') DEFAULT 'b';
      INSERT INTO {db}.char_cast(id,s,j) VALUES(1,'A',JSON_OBJECT('k','中文😀','quo''te','é-path')),(2,'a',JSON_OBJECT('k','第二😀','quo''te','é-other'))''')

def matches(db):
    if sql(f"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='{db}' AND table_name='char_cast'",True)!='1':return False
    query=f'SELECT id,HEX(s),j,tail FROM {db}.char_cast ORDER BY id'
    return sql(query)==sql(query,True)

def mutate(db):
    sql(f'''SET SESSION sql_mode='NO_BACKSLASH_ESCAPES';
      ALTER TABLE {db}.char_cast DROP INDEX unicode_json;
      ALTER TABLE {db}.char_cast ADD KEY quoted ((CAST(JSON_UNQUOTE(JSON_EXTRACT(j,'$."quo''te"')) AS CHAR(30) CHARACTER SET utf8mb4)));
      ALTER TABLE {db}.char_cast RENAME INDEX latin TO renamed;
      DELETE FROM {db}.char_cast WHERE id=1;
      UPDATE {db}.char_cast SET s='é',j=JSON_OBJECT('k','变化😀','quo''te','é\\changed'),tail='a' WHERE id=2''')

def evidence(db):
    assert sql(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_schema='{db}' AND table_name='char_cast'",True)=='4'
    assert sql(f"SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema='{db}' AND table_name='char_cast' AND EXPRESSION IS NOT NULL",True)=='3'
    query=f'SELECT id,HEX(s),j,tail FROM {db}.char_cast ORDER BY id'
    return dict(query=query,source=sql(query),target=sql(query,True),functional_indexes=3,visible_columns=4)
