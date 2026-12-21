# Automatic deploys

Written in 2026; review before use.

`auto-deploy.sh` lets an Airflow server deploy the `main` branch by itself, so that a merge
reaches the server without anyone running `deploy.sh`. It is optional: a server without it
is deployed with `deploy.sh` as before.

A systemd timer runs the script every five minutes. Each run:

1. Stops if docker is not running. On a server where docker is stopped, any docker command
   would start it and every container with it.
2. Fetches `origin` and stops if `main` has not moved, or if this version was refused before.
3. Refuses the version if `requirements.txt` or `amideploy/deploy` changed. Those need a
   deploy with restart: `bash ./deploy.sh <environment> restart`. It also refuses a version
   that changes `sql/`: someone has to run the new SQL against Snowflake first, and then
   deploy by hand with `bash ./deploy.sh <environment>`. Either one holds every later version
   as well, until that deploy by hand, with one alert when the hold begins and another only
   if a later version changes what has to be done by hand.
4. Waits, until a later run, while anything is in progress in Airflow: a running or queued
   run of a DAG that is not paused, or a running or queued task of any DAG that still exists.
   A task of a run in progress starts on whatever code is on the server at that moment.
5. Copies the new `amicontrol/dags` and `amiadapters` into the scheduler container and loads
   the DAG folder there, beside the running one, the way the scheduler does.
6. Looks again that nothing is in progress and that nobody else changed the server's
   checkout, then resets the checkout to the new version.
7. Loads the live DAG folder once more. If it fails while the version before it loads, the
   server goes back to the version before.

## What it refuses, and what it tries again

A version is refused, or taken back, only when its DAG folder fails to load twice, with a
good load of the version before it in between. `main.py` reads the configuration from
Snowflake and AWS each time it is loaded, so an outage there breaks every version, and no
version is blamed for it.

- A refused version is refused once: the script records it, sends one alert, and waits for
  `main` to move again. To have a version whose DAG folder did not load tried again without
  a new merge, delete `state/refused`.
- Anything else is tried again on the next run: a check that could not run, a load that timed
  out, a moment when the live version does not load either, a failed `git fetch`. If one of
  these lasts more than two hours (`STUCK_ALERT_HOURS`), the script sends one alert.
- A version that has waited more than 16 hours for a quiet server (`WAIT_ALERT_HOURS`) gets
  one alert, with the names of the DAGs in progress.
- A deploy that could not be confirmed keeps `state/pending`, and every run tries to confirm
  it before anything else, so newer versions wait behind it. If its alert arrives, run
  `./auto-deploy.sh --check origin/main` for the reason. Deleting `state/pending` accepts the
  deploy as it is.

Alerts go to the SNS topic in `ALERT_TOPIC_ARN`, if it is set. One that cannot be sent is
kept and sent by a later run. Everything the script does is written to `auto-deploy.log`
beside it, and what it remembers between runs is in the `state` folder beside it.

## What it does not do

- It does not build the image or restart the containers. A change that needs either is
  refused, and waits for `deploy.sh <environment> restart`.
- It does not run SQL. A change to `sql/` is refused, and waits for a person.
- It does not update a private Neptune adapter. `deploy.sh` updates that folder when
  `AMI_CONNECT_NEPTUNE_REPO_URL` is set; a change to the adapter still needs that.
- It does not take a lock that `deploy.sh` knows about. If someone deploys by hand while it
  is checking a version, it sees that the checkout changed and starts over on its next run.

## Check a version by hand

To run the checks on any version without changing anything:

```
./auto-deploy.sh --check origin/main
```

The exit status is 0 when the version passes, 1 when it would be refused, 2 when the version
does not exist, and 3 when the checks could not run, for example while another run holds the
lock. The check loads that version's code inside the production scheduler container, so run
it only on a version you would let run there.

## Install

On the server, as `ec2-user`:

```
mkdir -p /home/ec2-user/auto-deploy
cp /home/ec2-user/build/repo/amideploy/auto-deploy/{auto-deploy.sh,dag_folder_load.py,active_dag_runs.py} /home/ec2-user/auto-deploy/
cp -n /home/ec2-user/build/repo/amideploy/auto-deploy/auto-deploy.env.example /home/ec2-user/auto-deploy/auto-deploy.env
sudo cp /home/ec2-user/build/repo/amideploy/auto-deploy/ami-connect-auto-deploy.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
/home/ec2-user/auto-deploy/auto-deploy.sh --check origin/main
sudo systemctl enable --now ami-connect-auto-deploy.timer
```

Before the last step, put the alert topic's ARN in `auto-deploy.env`. The server's role needs
`sns:Publish` on that topic, and the `aws` command has to be installed.

The server runs the copy in `/home/ec2-user/auto-deploy`, not the one in its checkout, so a
change to these files takes effect only when someone copies them again.

## Switch off

```
sudo systemctl disable --now ami-connect-auto-deploy.timer
```
