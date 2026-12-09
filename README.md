# Job watcher

Checks LinkedIn (jobs posted in the last 24 hours, new ones only), ~70 company career pages, StepStone, Indeed, XING, Berlin Startup Jobs and Arbeitnow at 9, 11, 13, 15 and 17 Berlin time,
ranks new Berlin, Potsdam and remote data and AI roles against Deepthi's skills, and sends them to your phone (ntfy app or Telegram).

- Edit `config.yaml` to change roles, companies, skills or the salary floor (€75k).
- `data/jobs.csv` keeps every match; a daily Claude task uses it to add company notes, interview process and salary ranges.
- Run it now: Actions tab → job-watch → Run workflow.
