#!/usr/bin/env python3
"""The harness's own unit tests (test_*.py): no database, no NATS, no bridge; about a second."""
import pathlib, sys, unittest

here = str(pathlib.Path(__file__).resolve().parent)
found = unittest.defaultTestLoader.discover(here, pattern="test_*.py")
result = unittest.TextTestRunner().run(found)
sys.exit(0 if result.testsRun and result.wasSuccessful() else 1)
