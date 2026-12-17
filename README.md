# Yote-SQLObjectStore

A rooted-tree object store on top of SQL (SQLite or MariaDB). You define Perl classes with typed columns, and the
store builds the tables, loads objects lazily, tracks changes and saves them. Anything in the tree can be reached
by a path from the root, such as `/users/bob/name`, without writing SQL.

This is the storage layer of [yapi-server](https://github.com/ewolf/yapi-server).

## Synopsis

```perl
package MyApp::User;
use base 'Yote::SQLObjectStore::SQLite::Obj';
our %cols = (
    name    => 'VARCHAR(256)',
    email   => 'VARCHAR(256)',
    friends => '*ARRAY_*MyApp::User',      # array of User objects
);

package MyApp::Root;
use base 'Yote::SQLObjectStore::SQLite::Obj';
our %cols = (
    users => '*HASH<256>_*MyApp::User',    # hash of User objects, keys up to 256 chars
);

package main;
use Yote::SQLObjectStore;

my $store = Yote::SQLObjectStore->new( 'SQLite',
    BASE_DIRECTORY => '/path/to/data',     # the database is /path/to/data/SQLITE.db
    root_package   => 'MyApp::Root',
);
$store->make_all_tables( @INC_PATHS );     # create or update tables for the classes found there
$store->open;

my $root = $store->fetch_root;
my $bob  = $store->new_obj( 'MyApp::User', name => 'robert', email => 'bob@example.com' );
$root->get_users->{bob} = $bob;            # hashes and arrays act like normal Perl ones

$store->save;                              # writes everything that changed

say $store->fetch_string_path( '/users/bob/name' );   # robert
```

For MariaDB, pass `'MariaDB'` with `dbname`, `username` and `password`, and use `Yote::SQLObjectStore::MariaDB::Obj`
as the base class.

## Column types

Each class lists its fields in a package-level `%cols` hash.

| Type | Meaning |
|---|---|
| `VARCHAR(256)`, `INT`, `TEXT`, … | A plain database column |
| `VALUE` | A plain value of any kind |
| `*` | A reference to any object, array or hash |
| `*MyApp::User` | A reference to a `MyApp::User` object |
| `*ARRAY_<type>` | An array of `<type>`, for example `*ARRAY_VALUE` or `*ARRAY_*MyApp::User` |
| `*HASH<n>_<type>` | A hash with keys up to `n` characters, for example `*HASH<256>_VALUE` |

These nest: `*HASH<256>_*ARRAY_*` is a hash of arrays of any reference.

Setting a field that isn't in `%cols` dies, and so does storing the wrong kind of reference.

## Features

- **Accessors:** every column gets `get_<name>` and `set_<name>`. `get_<name>($default)` sets the value the first
  time.
- **Paths:** `fetch_string_path('/a/b/3/c')` walks hash keys, array indexes and fields from the root.
  `fetch_path(@segments)` takes the segments as a list, so keys may contain slashes. `ensure_path`, `set_path`,
  `has_path` and `del_path` create, set, test and delete along a path. `ensure_path` runs in a transaction.
- **Tables follow the classes:** `make_all_tables(@INC_PATHS)` scans those directories for object classes and
  creates or updates their tables. `make_all_tables_sql` returns the SQL instead of running it, so you can review it
  first. `bin/db_refresh.pl` does this for MariaDB from the command line.
- **Lazy loading and caching:** objects load on first use and are held only once in memory.
- **Transactions:** `start_transaction`, `commit_transaction`, `rollback_transaction`.

## Requirements

Perl 5.16+, `DBI`, `DBD::SQLite` and/or `DBD::MariaDB`, `File::Grep`, `Set::Scalar`.

## Related

- [Yote-ObjectStore](https://github.com/ewolf/Yote-ObjectStore): the same idea on binary record files, with no schema.
- [Yote-Locker](https://github.com/ewolf/Yote-Locker): the file lock used by the record-file stores.

## License

Artistic License 2.0. See [LICENSE](LICENSE).
