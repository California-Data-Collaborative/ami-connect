# Automatic deploys

Written in 2026; review before use.

`auto-deploy.sh` lets an Airflow server deploy the `main` branch by itself, so that a merge
reaches the server without anyone running `deploy.sh`. It is optional: a server without it
is deployed with `deploy.sh` as before.

A systemd timer runs the script every five minutes. Each run:

1. Fetches `origin` and stops if `main` has not moved, or if this version was refused before.
2. Stops if docker is not running. On a server where docker is stopped, any docker command
   would start it and every container with it.
3. Refuses the version if `requirements.txt` or `amideploy/deploy` changed. Those need a
   deploy with restart: `bash ./deploy.sh <environment> restart`.
4. Waits, until a later run, while any DAG run is running or queued. A task of a run in
   progress starts on whatever code is on the server at that moment.
5. Copies the new `amicontrol/dags` and `amiadapters` into the scheduler container and loads
   the DAG folder there, beside the running one. A version whose folder does not load is
   refused.
6. Resets the server's checkout to the new version.
7. Asks Airflow for import errors 90 seconds later, and puts the old version back if there
   are any.

A refused version is refused once: the script records it, sends one alert if
`ALERT_TOPIC_ARN` is set, and waits for `main` to move again. Everything it does is written
to `auto-deploy.log` beside the script.

To run the checks on any version without changing anything:

```
./auto-deploy.sh --check origin/main
```

## Install

On the server, as `ec2-user`:

```
mkdir -p /home/ec2-user/auto-deploy
cp /home/ec2-user/build/repo/amideploy/auto-deploy/{auto-deploy.sh,dag_folder_load.py,active_dag_runs.py} /home/ec2-user/auto-deploy/
cp /home/ec2-user/build/repo/amideploy/auto-deploy/auto-deploy.env.example /home/ec2-user/auto-deploy/auto-deploy.env
sudo cp /home/ec2-user/build/repo/amideploy/auto-deploy/ami-connect-auto-deploy.{service,timer} /etc/systemd/system/
sudo systemctl daemon-reload
/home/ec2-user/auto-deploy/auto-deploy.sh --check origin/main
sudo systemctl enable --now ami-connect-auto-deploy.timer
```

The server runs the copy in `/home/ec2-user/auto-deploy`, not the one in its checkout, so a
change to these files takes effect only when someone copies them again.

## Switch off

```
sudo systemctl disable --now ami-connect-auto-deploy.timer
```
