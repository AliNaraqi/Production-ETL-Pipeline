"""
scripts/setup.py
One-command project bootstrap:
  1. Generate + extract all data
  2. Validate with Great Expectations
  3. Load raw into DuckDB
  4. Run dbt transformations
  5. Print next steps

Run:  python scripts/setup.py
"""
import sys
from pathlib import Path
from rich.console import Console
from rich.table import Table
from rich.panel import Panel

sys.path.insert(0, str(Path(__file__).parent.parent))

console = Console()


def main():
    console.print(Panel.fit(
        "[bold]ETL Pipeline — Full Setup[/bold]\n"
        "[dim]Prefect · dbt · DuckDB · Great Expectations[/dim]",
        border_style="blue",
    ))

    # 1. Extract
    console.print("\n[bold blue][1/4] Extracting data…[/bold blue]")
    from ingestion.sources import extract_all
    data = extract_all()
    for name, df in data.items():
        console.print(f"  ✓ {name}: {len(df):,} rows")

    # 2. Validate
    console.print("\n[bold blue][2/4] Running Great Expectations validation…[/bold blue]")
    from validation.expectations import validate_all
    from validation.reporter import save_html_report, log_validation_run
    import uuid
    run_id = str(uuid.uuid4())[:12]
    results = validate_all(data)

    table = Table(show_header=True, header_style="bold dim")
    table.add_column("Table");  table.add_column("Checks");
    table.add_column("Passed"); table.add_column("Failed"); table.add_column("Status")
    for t, r in results.items():
        ok = r.get("all_passed", True)
        table.add_row(
            t,
            str(r.get("total_checks", 0)),
            f"[green]{r.get('passed', 0)}[/green]",
            f"[red]{r.get('failed', 0)}[/red]",
            "✅ PASS" if ok else "❌ FAIL",
        )
    console.print(table)
    report = save_html_report(results, run_id)
    console.print(f"  Report saved: {report}")
    log_validation_run(results, run_id)

    # 3. Load raw
    console.print("\n[bold blue][3/4] Loading raw data into DuckDB…[/bold blue]")
    from ingestion.loader import load_all_raw
    counts = load_all_raw()
    for t, n in counts.items():
        console.print(f"  ✓ raw.{t}: {n:,} rows")

    # 4. dbt
    console.print("\n[bold blue][4/4] Running dbt (deps + run + test)…[/bold blue]")
    import subprocess, config
    deps = subprocess.run(
        ["dbt", "deps", "--profiles-dir", ".", "--project-dir", "."],
        cwd=config.DBT_PROJECT_DIR, capture_output=True, text=True,
    )
    console.print("  ✅ dbt deps" if deps.returncode == 0 else "  ❌ dbt deps")
    for cmd, label in [
        (["dbt", "run",  "--profiles-dir", ".", "--project-dir", "."], "dbt run"),
        (["dbt", "test", "--profiles-dir", ".", "--project-dir", "."], "dbt test"),
    ]:
        res = subprocess.run(cmd, cwd=config.DBT_PROJECT_DIR,
                             capture_output=True, text=True)
        icon = "✅" if res.returncode == 0 else "❌"
        console.print(f"  {icon} {label}")
        if res.returncode != 0:
            console.print(f"  [dim]{res.stdout[-800:]}[/dim]")

    # Done
    console.print(Panel.fit(
        "[bold green]Setup complete![/bold green]\n\n"
        "[dim]Dashboard:  [/dim]streamlit run dashboard/app.py\n"
        "[dim]Prefect UI: [/dim]prefect server start\n"
        "[dim]Schedule:   [/dim]python scripts/deploy.py\n"
        "[dim]Tests:      [/dim]pytest tests/ -v",
        border_style="green",
    ))


if __name__ == "__main__":
    main()
