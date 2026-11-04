"""python -m newsfeeder [--instance NAME] [--home DIR] [--port N] [COMMAND]  (no command = run the daemon)."""
import sys

from newsfeeder.cli import main

if __name__ == "__main__":
    sys.exit(main())
