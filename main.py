import argparse
import sys
from pathlib import Path

from backend.config.config import MetadataInputConfig


def main():
    parser = argparse.ArgumentParser(description="TurboVault4dbt", allow_abbrev=False)
    parser.add_argument("--db", metavar="PATH", type=Path, help="SQLite metadata file for this run")
    args, qt_args = parser.parse_known_args()

    db_path = None
    if args.db is not None:
        db_path = args.db.expanduser()
        if not db_path.is_file():
            parser.error(f"--db must point to an existing file: {db_path}")
        db_path = db_path.resolve()

    config = MetadataInputConfig(db_path=db_path).data
    if db_path is not None and "Database" not in config["validSourcePlatforms"]:
        parser.error("--db requires the other [Database] settings in backend/config/config.ini")

    from PyQt5.QtWidgets import QApplication
    from frontend.pyqt5 import MainApp

    app = QApplication([sys.argv[0], *qt_args])
    window = MainApp(configData=config)
    window.show()
    sys.exit(app.exec_())


if __name__ == '__main__':
    main()
