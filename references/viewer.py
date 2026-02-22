import sqlite3
import json
import argparse
from rich.console import Console
from rich.table import Table
from rich import box

def view_logs(db_path="gofile_discovery.db", status_filter=None, limit=50):
    console = Console()
    
    try:
        conn = sqlite3.connect(db_path)
        conn.row_factory = sqlite3.Row
        cursor = conn.cursor()
        
        query = "SELECT * FROM discovery_logs"
        params = []
        
        if status_filter:
            query += " WHERE status = ?"
            params.append(status_filter)
            
        query += " ORDER BY discovered_at DESC LIMIT ?"
        params.append(limit)
        
        cursor.execute(query, params)
        rows = cursor.fetchall()
        
        if not rows:
            console.print("[yellow]No records found.[/yellow]")
            return

        table = Table(title=f"Discovery Logs (Filter: {status_filter or 'ALL'})", box=box.ROUNDED)
        table.add_column("Content ID", style="cyan", justify="center")
        table.add_column("Status", justify="center")
        table.add_column("Code", justify="right")
        table.add_column("Discovered At", style="dim")
        table.add_column("Data Snippet", style="magenta")

        for row in rows:
            # 상태에 따른 색상 처리
            status_style = "green" if row["status"] == "success" else "white"
            if row["status"] == "not_found":
                status_style = "dim"
            elif row["status"] == "error":
                status_style = "red"

            # 데이터 스니펫 (너무 길면 자르기)
            data_str = row["data"]
            try:
                data_json = json.loads(data_str)
                # 성공했을 때 유의미한 정보가 있다면 보여주기 (예: folder name 등)
                if row["status"] == "success" and "data" in data_json:
                    # Gofile API 구조에 따라 다를 수 있음, 일단 data 필드 요약
                    data_summary = str(data_json["data"])[:50] + "..."
                else:
                    data_summary = data_str[:50] + "..."
            except:
                data_summary = data_str[:50] + "..."

            table.add_row(
                row["content_id"],
                f"[{status_style}]{row['status']}[/]",
                str(row["response_code"]),
                row["discovered_at"],
                data_summary
            )

        console.print(table)
        
        # 요약 통계
        cursor.execute("SELECT status, COUNT(*) as count FROM discovery_logs GROUP BY status")
        stats = cursor.fetchall()
        console.print("\n[bold]Summary:[/bold]")
        for stat in stats:
            console.print(f"- {stat['status']}: {stat['count']}")

    except sqlite3.Error as e:
        console.print(f"[red]Database Error: {e}[/red]")
    finally:
        if conn:
            conn.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="View Gofile Discovery Logs")
    parser.add_argument("--status", "-s", help="Filter by status (e.g., success, not_found, error)")
    parser.add_argument("--limit", "-n", type=int, default=50, help="Number of records to show (default: 50)")
    parser.add_argument("--all", "-a", action="store_true", help="Show all records (overrides status filter)")
    
    args = parser.parse_args()
    
    filter_val = args.status
    if args.all:
        filter_val = None
        
    view_logs(status_filter=filter_val, limit=args.limit)
