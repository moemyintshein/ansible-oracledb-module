# ansible-oracledb-module

A custom Ansible module for running SQL statements against Oracle Database using the
[`python-oracledb`](https://python-oracledb.readthedocs.io/) driver.

The module uses python-oracledb's **thin mode**, so no Oracle Instant Client
installation is required.

## Requirements

- Ansible 2.9+ (or ansible-core)
- Python 3.8+
- The `oracledb` Python package

## Installation

1. Install the Oracle Python driver:

   ```bash
   pip install oracledb
   ```

   Make sure it is installed in the same Python environment Ansible uses. If in
   doubt, install it explicitly with that interpreter:

   ```bash
   python3 -m pip install oracledb
   ```

2. Make the module available to Ansible. The module is located at
   `library/oracle_query.py`. Ansible automatically loads modules from a `library/`
   directory next to the playbook, so running the example playbooks from this
   repository requires no extra setup.

   For playbooks stored elsewhere, either copy `library/oracle_query.py` into your
   project's `library/` directory or point Ansible to this repository's library:

   ```bash
   export ANSIBLE_LIBRARY=/path/to/ansible-oracledb-module/library
   ```

   Or set it in `ansible.cfg`:

   ```ini
   [defaults]
   library = /path/to/ansible-oracledb-module/library
   ```

## Module: `oracle_query`

### Parameters

| Parameter  | Required | Type          | Default | Description                                                                 |
|------------|----------|---------------|---------|-----------------------------------------------------------------------------|
| `user`     | yes      | str           |         | Oracle database user.                                                       |
| `password` | yes      | str           |         | Oracle database password. Marked `no_log`, so it is not written to logs.    |
| `dsn`      | yes      | str           |         | Oracle connection string, e.g. `host:1521/service_name`.                    |
| `query`    | yes      | str           |         | SQL statement to execute.                                                   |
| `params`   | no       | list of str   | `[]`    | Bind parameters passed to the query.                                        |
| `commit`   | no       | bool          | `false` | Commit after executing. Required for `INSERT`, `UPDATE`, and `DELETE`.      |

### Return values

| Key       | Type | Description                                                                                 |
|-----------|------|---------------------------------------------------------------------------------------------|
| `rows`    | list | Result rows when the query starts with `SELECT`; otherwise an empty list.                   |
| `changed` | bool | Always `false`; the module does not track whether data was modified.                        |

## Usage

### Run a SELECT query

See [`select_query.yaml`](select_query.yaml):

```yaml
- name: Run query against Oracle DB using custom module
  hosts: localhost
  gather_facts: false
  tasks:
    - name: Run SELECT query for DUMMY_TABLE
      oracle_query:
        user: "{{ user }}"
        password: "{{ password }}"
        dsn: "{{ db_url }}"
        query: "SELECT COLUMN1, COLUMN2 FROM DUMMY_TABLE"
      register: result

    - name: Show query results formatted as CSV
      debug:
        msg: "{{ result.rows | map('join', ', ') | list }}"
```

Run it with:

```bash
ansible-playbook select_query.yaml \
  -e user=my_user \
  -e password=my_password \
  -e db_url=dbhost:1521/myservice
```

### Run UPDATE queries and commit

Set `commit: true`, otherwise the changes are rolled back when the connection
closes. See [`update_query.yaml`](update_query.yaml):

```yaml
- name: Run first UPDATE query for DUMMY_TABLE
  oracle_query:
    user: "{{ user }}"
    password: "{{ password }}"
    dsn: "{{ db_url }}"
    query: "{{ first_query }}"
    commit: true
```

```bash
ansible-playbook update_query.yaml \
  -e user=my_user \
  -e password=my_password \
  -e db_url=dbhost:1521/myservice \
  -e "first_query=UPDATE DUMMY_TABLE SET COLUMN1 = 'new value' WHERE COLUMN2 = 'old value'" \
  -e "second_query=UPDATE DUMMY_TABLE SET COLUMN2 = 'other value' WHERE COLUMN1 = 'new value'"
```

### Use bind parameters

```yaml
- name: Select with bind parameters
  oracle_query:
    user: "{{ user }}"
    password: "{{ password }}"
    dsn: "{{ db_url }}"
    query: "SELECT COLUMN1 FROM DUMMY_TABLE WHERE COLUMN2 = :1"
    params:
      - "some value"
  register: result
```

## Security notes

- Store database credentials in Ansible Vault instead of committing plaintext
  passwords.
- The `password` parameter is marked `no_log`, so Ansible hides it in output and
  logs.

## Repository contents

- `library/oracle_query.py` – the custom Ansible module.
- `select_query.yaml` – example SELECT playbook.
- `update_query.yaml` – example UPDATE + SELECT playbook.
