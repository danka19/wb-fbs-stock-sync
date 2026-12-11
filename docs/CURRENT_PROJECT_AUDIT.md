# Verification status

Python 3.13 and Git are used for the initial development snapshot. The test command is `python -B -m unittest discover -s tests`.

Automated coverage uses loopback HTTP fixtures for inventory, order discovery, supply assignment and marking, including ambiguity after remote writes. Endpoint security tests check the official production and sandbox host pairs without contacting them. Access, rate limits and endpoint availability on a particular seller account require a separately authorized integration check.
