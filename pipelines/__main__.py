# pipelines/__main__.py
import argparse

from pipelines.flows import flow_elt_air


def main():
    parser = argparse.ArgumentParser(
        description="Pipeline ELT Qualité de l'Air (INERIS)"
    )
    parser.add_argument(
        "-d",
        "--date",
        type=str,
        default=None,
        help="Date cible YYYY-MM-DD (par défaut : J-1)",
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Démarre le serveur/daemon Prefect au lieu d'un run direct.",
    )

    args = parser.parse_args()

    if args.serve:
        flow_elt_air.serve(
            name="ingestion-quotidienne-air",
            cron="0 6 * * *",
            tags=["ineris", "qualite-air"],
            description="Pipeline ELT quotidien INERIS",
        )
    else:
        flow_elt_air(date_voulue=args.date)


if __name__ == "__main__":
    main()
