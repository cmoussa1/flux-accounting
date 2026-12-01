.. flux-help-section: flux account

======================
flux-account-pop-db(1)
======================


SYNOPSIS
========

**flux** **account** **pop-db** [OPTIONS]

DESCRIPTION
===========

.. program:: flux account pop-db

:program:`flux account pop-db` will populate an already-existing
flux-accounting database with a ``.csv`` file.

Importing ``association_table.csv`` also initializes completed-job usage
tracking for each imported association, including usage bins in periodic
decay mode. When restoring separate CSV files for usage checkpoints or bins,
import those files before ``association_table.csv`` to preserve their values.
If the CSV provides a nonzero usage total and there is no checkpoint, tracking
starts with jobs completed after the import. In periodic decay mode, that
total is also stored in the current usage bin so that it is kept by the next
usage update and decays like other usage.

For associations imported before usage tracking was initialized by this
command, run ``flux account-update-db`` to create any missing usage rows.

.. option:: -u, --users

    Path to a ``.csv`` file containing user information.

.. option:: -b, --banks

    Path to a ``.csv`` file containing bank information.

The order of elements required for populating the ``association_table`` are as
follows:

**Username,UserID,Bank,Shares,MaxRunningJobs,MaxActiveJobs,MaxNodes,Queues**

**Shares,MaxRunningJobs,MaxActiveJobs,MaxNodes** can be left blank (``''``) in
the ``.csv`` file for a given row.

The order of elements required for populating the ``bank_table`` are as
follows:

**Bank,ParentBank,Shares**

**Shares** can be left blank (``''``) in the ``.csv`` file for a given row.
