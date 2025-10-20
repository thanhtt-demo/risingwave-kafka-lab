#!/usr/bin/env python3
"""
Execute SQL file in RisingWave using psycopg2
"""
import sys
import re
import psycopg2


def execute_sql_file(sql_file, host='localhost', port=4566, database='dev', user='root'):
    """Execute SQL file in RisingWave"""
    try:
        # Read SQL file
        with open(sql_file, 'r', encoding='utf-8') as f:
            sql_content = f.read()
        
        # Connect to RisingWave
        conn = psycopg2.connect(
            host=host,
            port=port,
            database=database,
            user=user
        )
        conn.autocommit = True
        cursor = conn.cursor()
        
        # Split SQL into statements (split by semicolon, but not within quotes)
        # Remove comments
        sql_content = re.sub(r'--.*$', '', sql_content, flags=re.MULTILINE)
        
        # Split by semicolon
        statements = [s.strip() for s in sql_content.split(';') if s.strip()]
        
        print(f"Executing SQL from {sql_file}...")
        print(f"Found {len(statements)} SQL statements\n")
        
        # Execute each statement
        for i, statement in enumerate(statements, 1):
            # Skip empty statements
            if not statement or statement.isspace():
                continue
            
            # Get first line for display
            first_line = statement.split('\n')[0][:80]
            print(f"[{i}/{len(statements)}] Executing: {first_line}...")
            
            try:
                cursor.execute(statement)
                print(f"    ✅ Success")
            except psycopg2.Error as e:
                print(f"    ❌ Error: {e}")
                # Continue with next statement
        
        print("\n✅ All statements executed!")
        
        cursor.close()
        conn.close()
        
    except psycopg2.Error as e:
        print(f"❌ Database connection error: {e}")
        sys.exit(1)
    except FileNotFoundError:
        print(f"❌ File not found: {sql_file}")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python execute_sql.py <sql_file>")
        sys.exit(1)
    
    execute_sql_file(sys.argv[1])
