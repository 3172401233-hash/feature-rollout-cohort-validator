#!/usr/bin/env python3
"""Root convenience entry point for ``python validate.py``."""

from feature_rollout_cohort_validator.validator import main


if __name__ == "__main__":
    raise SystemExit(main())
