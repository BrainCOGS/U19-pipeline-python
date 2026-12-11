#!/bin/bash
# Source before setup so initialization and command failures are reported too.
#
# Shell startup files (.bashrc, .bash_profile, conda's hook) are not written for
# errexit: a harmless nonzero status in them (e.g. `killall ssh-agent` with no
# agent running) would abort the job. Wrap them in cron_failure_pause and
# cron_failure_resume.
#
# Wrappers pull with cron_git_pull, not a bare `git pull --autostash`.
CRON_FAILURE_CONDA_ENV="U19-pipeline_python_env3"
CRON_FAILURE_DATAJOINT_PIN="datajoint==0.14.10"

cron_failure_python() {
    # Print the command (one word per line) that runs the notification helper.
    if [ -n "${CRON_NOTIFICATION_PYTHON:-}" ]; then
        printf '%s\n' "$CRON_NOTIFICATION_PYTHON"
        return
    fi
    local candidate
    for candidate in \
        "${CONDA_PREFIX:+$CONDA_PREFIX/bin/python}" \
        "/home/u19prod@pu.win.princeton.edu/anaconda3/envs/$CRON_FAILURE_CONDA_ENV/bin/python" \
        "$HOME/anaconda3/envs/$CRON_FAILURE_CONDA_ENV/bin/python" \
        "$HOME/miniconda3/envs/$CRON_FAILURE_CONDA_ENV/bin/python"; do
        if [ -n "$candidate" ] && [ -x "$candidate" ] &&
            "$candidate" -c 'import datajoint' >/dev/null 2>&1; then
            printf '%s\n' "$candidate"
            return
        fi
    done
    if [ -z "${DEV_NOTIFICATIONS_WEBHOOK:-}" ] && command -v uv >/dev/null 2>&1; then
        # The helper only needs DataJoint to look up the webhook.
        printf '%s\n' uv run --no-project --with "$CRON_FAILURE_DATAJOINT_PIN" python
        return
    fi
    command -v python3 >/dev/null 2>&1 && echo python3 || echo python
}

cron_failure_report() {
    local status=$1 command=$2
    trap - ERR
    set +e
    printf 'Cron job %s failed (exit %s): %s\n' "$CRON_JOB_NAME" "$status" "$command" >&2
    local -a python_cmd
    mapfile -t python_cmd < <(cron_failure_python)
    "${python_cmd[@]}" "$CRON_FAILURE_HELPER_DIR/cron_failure_notification.py" "$CRON_JOB_NAME" "$status" "$command" || \
        printf 'Failed to send cron failure notification for %s\n' "$CRON_JOB_NAME" >&2
    exit "$status"
}

cron_failure_warn() {
    # Report a problem that doesn't stop the job (Slack shows a warning).
    local message=$1
    printf 'Cron job %s warning: %s\n' "$CRON_JOB_NAME" "$message" >&2
    local -a python_cmd
    mapfile -t python_cmd < <(cron_failure_python)
    "${python_cmd[@]}" "$CRON_FAILURE_HELPER_DIR/cron_failure_notification.py" "$CRON_JOB_NAME" warning "$message" || \
        printf 'Failed to send cron warning for %s\n' "$CRON_JOB_NAME" >&2
    return 0
}

cron_git_pull() {
    # Pull the checkout in the current directory, keeping local edits
    # (--autostash). Problems are warnings: the job always runs, on the pulled
    # code or on the code that was checked out.
    # - --ff-only: a checkout with local commits that diverge from upstream
    #   fails without starting a merge or rebase, so it never runs on conflict
    #   markers. A merge someone is resolving by hand is left alone.
    # - When a stashed edit clashes with upstream, git leaves conflict markers
    #   and still exits 0. Conflicted files are put back to the pulled version,
    #   and a file upstream deleted or untracked is removed; the edits stay in
    #   `git stash list`.
    #
    # Several wrappers pull the same checkout, and two pulls at once fail
    # ("fetching ref refs/remotes/origin/master failed: incorrect old value
    # provided"), so pulls take turns through a lock on the checkout directory.
    local lock_fd timeout=${CRON_GIT_PULL_LOCK_TIMEOUT:-600}
    exec {lock_fd}<"$PWD"
    if flock -w "$timeout" "$lock_fd"; then
        # Closing lock_fd for the call keeps the lock (bash keeps a
        # close-on-exec copy until it returns), and git's children, such as
        # ssh, don't inherit it, so a lingering one can't hold the lock.
        cron_git_pull_locked {lock_fd}<&-
    else
        cron_failure_warn "another git pull in $PWD held the lock for $timeout s; the job runs on the checked-out code"
    fi
    exec {lock_fd}<&-
}

cron_git_pull_locked() {
    local conflicted
    if ! git pull --ff-only --autostash; then
        cron_failure_warn "git pull --ff-only --autostash in $PWD failed; the job runs on the checked-out code"
        return 0
    fi
    conflicted=$(git diff --name-only --diff-filter=U)
    if [ -z "$conflicted" ]; then
        return 0
    fi
    # A path that isn't in HEAD (upstream deleted or untracked it) can't be
    # checked out, so it is removed. Every command is guarded: a failure here
    # is a warning, not a job failure.
    local path reset_ok=true
    while IFS= read -r -d '' path; do
        if git cat-file -e "HEAD:$path" 2>/dev/null; then
            git checkout HEAD -- "$path" || reset_ok=false
        else
            git rm -q -f -- "$path" || reset_ok=false
        fi
    done < <(git diff -z --name-only --diff-filter=U)
    git reset -q || reset_ok=false
    if $reset_ok; then
        cron_failure_warn "git pull --autostash in $PWD: local edits to $(echo $conflicted) conflicted with upstream; reset to upstream, the edits are kept in git stash"
    else
        cron_failure_warn "git pull --autostash in $PWD: could not reset the conflicted files $(echo $conflicted); the job runs on the pulled code"
    fi
}

cron_failure_pause() {
    trap - ERR
    set +e +E
}

cron_failure_resume() {
    set -E -e
    trap 'cron_failure_report "$?" "$BASH_COMMAND"' ERR
}

cron_failure_resume
