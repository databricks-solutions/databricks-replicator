#!/usr/bin/env python3
"""
Main CLI entry point for the data replication system.

This module provides a lightweight CLI wrapper that defers heavy imports
until the command is actually executed.
"""

import sys


def main():
    """Main CLI entry point that defers heavy imports."""
    # Subcommands are dispatched before the replication parser, whose first
    # positional is the config file, so `data-replicator <config.yaml>` is unchanged.
    if len(sys.argv) > 1 and sys.argv[1] == "generate-config":
        from data_replication.generate_config.cli import run as run_generate_config

        return run_generate_config(sys.argv[2:])

    try:
        # Import the actual main function only when needed
        from data_replication.main import main as main_impl

        return main_impl()
    except ImportError as e:
        print(f"Error importing data replication modules: {e}", file=sys.stderr)
        print(
            "Make sure all dependencies are installed correctly.",
            file=sys.stderr,
        )
        return 1
    except Exception as e:
        print(f"Error running data replication: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
