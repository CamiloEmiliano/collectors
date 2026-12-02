# Execution & Git Safety Rules

- **NEVER run `git push`**: All pushes to remote repositories must be performed manually by the user. Only local staging and commits may be run upon explicit user request.
- **Never commit secrets or raw datasets**: Never stage `.env`, `.env.*`, raw `.pcap` / `.pcap.gz` archives, or bulk market/filing data artifacts into git.
