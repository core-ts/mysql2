# mysql2-core

MySQL database adapter and utility library for the `core-ts` ecosystem.

`mysql2-core` wraps the callback-based [`mysql2`](https://www.npmjs.com/package/mysql2) driver and exposes Promise-based database operations through a small set of interfaces and manager classes. It also provides MySQL-oriented helpers for batch writes, metadata-driven persistence, result mapping, health checks, and streaming exports.

The library is intended to keep MySQL driver details behind a reusable database interface while allowing applications and higher-level libraries to work with SQL statements and typed results.

## Contents

- [Design and responsibilities](#design-and-responsibilities)
- [Installation](#installation)
- [Quick start](#quick-start)
- [Database interfaces](#database-interfaces)
- [Executing SQL](#executing-sql)
- [Pool and connection management](#pool-and-connection-management)
- [PoolManager](#poolmanager)
- [Transactions](#transactions)
- [Batch execution](#batch-execution)
- [Metadata and SQL generation](#metadata-and-sql-generation)
- [Result mapping and boolean conversion](#result-mapping-and-boolean-conversion)
- [Dynamic SQL Field Helpers](#dynamic-sql-field-helpers)
- [Error Handling](#error-handling)
- [Writers](#writers)
- [Streaming export](#streaming-export)
- [Health checks](#health-checks)
- [Other utilities](#other-utilities)
- [Configuration and behavior notes](#configuration-and-behavior-notes)
- [Public API reference](#public-api-reference)
- [Example](#example)
- [Ecosystem](#ecosystem)
- [License](#license)

## Design and responsibilities

`mysql2-core` is the MySQL-specific integration layer. It uses `mysql2` for connections and SQL execution, then adapts the driver's callback APIs into Promise-returning functions.

Its main responsibilities are:

1. Create and manage a MySQL connection pool.
2. Implement the `DB` and `Transaction` execution contracts exported by this package.
3. Execute SQL statements and return affected-row counts or typed query results.
4. Run batches of statements sequentially or as a transaction.
5. Convert metadata-driven objects into MySQL `INSERT`, `UPDATE`, and upsert statements.
6. Map result columns to application property names and convert configured boolean fields.
7. Export query results row by row through a formatter and writer.
8. Provide a MySQL health checker.

A typical integration looks like this:

```text
Application / UseCase
        |
        v
Database interface (DB)
        |
        v
   PoolManager (class)
        |
        v
   mysql2 Pool
        |
        v
      MySQL
```

Higher-level libraries such as `sql-core` can provide database-independent repositories and SQL-building functionality. `mysql2-core` supplies the concrete MySQL execution layer. This package does not declare a dependency on `sql-core`; it exports its own `DB`, `Transaction`, `Executor`, `Attribute`, `Attributes`, and `Statement` contracts from `src/metadata.ts`.

## Installation

Install `mysql2-core` and `mysql2` in the consuming application:

```bash
npm install mysql2-core mysql2
```

## Quick start

Create a pool, wrap it in `PoolManager`, and use the manager's Promise-based methods:

```typescript
import { createPool } from "mysql2"
import { PoolManager } from "mysql2-core"

const pool = createPool({
  host: "localhost",
  database: "app",
  user: "root",
  password: "password"
})

const db = new PoolManager(pool)

interface User {
  id: string
  username: string
}

function findUser(id: string): Promise<User | null> {
  return db.queryOne<User>(
    "select id, username from users where id = ?",
    [id],
  )
}

function createUser(id: string, username: string): Promise<number> {
  return db.execute(
    "insert into users(id, username) values(?, ?)",
    [id, username],
  )
}
```

## Database interfaces

The package exports its database contracts from `src/metadata.ts`.

```text
        Executor
           │
 ┌─────────┴─────────┐
 │                   │
DB              Transaction
```

The main design is based on three concepts:

```text
Executor
   │
   ├── DB
   │    └── beginTransaction()
   │
   └── Transaction
        ├── commit()
        └── rollback()
```

This allows application code to depend on `DB` and `Transaction` rather than directly depending on `Pool` and `PoolConnection`.

### `Executor`

An `Executor` represents an object that can run SQL statements:

```typescript
export interface Executor {
  driver: string
  param(i: number): string
  execute(sql: string, args?: any[]): Promise<number>
  executeBatch(statements: Statement[], requireFirstAffected?: boolean): Promise<number>
  query<T>(sql: string, args?: any[], map?: StringMap, bools?: Attribute[]): Promise<T[]>
  queryOne<T>(sql: string, args?: any[], map?: StringMap, bools?: Attribute[]): Promise<T | null>
  executeScalar<T>(sql: string, args?: any[]): Promise<T | null>
  count(sql: string, args?: any[]): Promise<number>
}
```

The `driver` value on the MySQL managers is `"mysql"`. `param(i)` returns `"?"`; the index is accepted to match the common contract, but MySQL uses the same placeholder for each parameter.

### `DB` and `Transaction`

`DB` extends `Executor` with `beginTransaction()`:

```typescript
export interface DB extends Executor {
  beginTransaction(): Promise<Transaction>
}
```

`Transaction` extends `Executor` with `commit()` and `rollback()`:

```typescript
export interface Transaction extends Executor {
  commit(): Promise<void>
  rollback(): Promise<void>
}
```

`PoolManager` implements `DB`. `PoolConnectionManager` implements `Transaction` and delegates work to one checked-out `PoolConnection`.

### `Statement`, `StringMap`, and metadata types

```typescript
export interface Statement {
  query: string
  params?: any[]
}

export interface StringMap {
  [key: string]: string
}
```

The `Attribute` and `Attributes` interfaces describe property-to-column metadata and are used by the SQL builders, writers, boolean conversion, and export mapping.

## Executing SQL

The package exports standalone functions that accept either a `Pool` or a `PoolConnection` where applicable.

### Execute a statement

```typescript
import { execute } from "mysql2-core"

const affectedRows = await execute(
  pool,
  "update users set username = ? where id = ?",
  ["Alice", "user-001"],
)
```

`execute` uses `mysql2`'s `execute` method and resolves to `ResultSetHeader.affectedRows`.


### `executeBatch`

`executeBatch()` obtains a connection, runs the batch in a transaction, and releases the connection afterward.

```ts
import { executeBatch, Statement } from "mysql2-core"

const statements: Statement[] = [
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [1, "Alice"]
  },
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [2, "Bob"]
  }
]

const count = await executeBatch(
  pool,
  statements
)
```

Its lifecycle is:

```text
getConnection()
      │
      ▼
beginTransaction()
      │
      ▼
execute statements
      │
      ├── success ──► commit()
      │
      └── error ────► rollback()
      │
      ▼
connection.release()
```

The connection is released even when execution fails.

### `executeBatchConnectionTx`

Use `executeBatchConnectionTx()` when the caller already owns a `PoolConnection` but wants the function to manage the transaction.

```ts
import { executeBatchConnectionTx, getConnection, Statement } from "mysql2-core"

const statements: Statement[] = [
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [1, "Alice"]
  },
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [2, "Bob"]
  }
]

const connection = await getConnection(pool)

await executeBatchConnectionTx(
  connection,
  statements
)
```

### `executeBatchConnection`

Use `executeBatchConnection()` when the caller owns both the connection and transaction lifecycle.

```ts
import { executeBatchConnection, getConnection, Statement } from "mysql2-core"

const statements: Statement[] = [
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [1, "Alice"]
  },
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [2, "Bob"]
  }
]

const connection = await getConnection(pool)

await executeBatchConnection(
  connection,
  statements
)
```

This allows the statements to participate in an existing transaction.

### Query rows

```typescript
import { query, queryOne, executeScalar, count } from "mysql2-core"

const users = await query<User>(pool, "select id, username from users")
const user = await queryOne<User>(pool, "select id, username from users where id = ?", [id])
const total = await count(pool, "select count(*) as total from users")
const firstValue = await executeScalar<string>(pool, "select username from users where id = ?", [id])
```

- `query` resolves to an array (including an empty array when there are no rows).
- `queryOne` returns the first result or `null`.
- `executeScalar` returns the first property value of the first row or `null`.
- `count` converts a `null` scalar result to `0`.

### Connection and Transaction helpers

The library exposes transaction helpers:

```ts
import { beginTransaction, commit, rollback } from "mysql2-core"
```

Example:

```ts
const connection = await getConnection(pool)

try {
  await beginTransaction(connection)

  await execute(
    connection,
    "insert into users(name) values(?)",
    ["John"]
  )

  await commit(connection) // release connection inside commit
} catch (err) {
  await rollback(connection) // release connection inside rollback
  throw err
}
```

### Parameter normalization

`toArray(args)` normalizes query parameters before passing them to `mysql2`:

- Missing arguments become an empty array.
- `undefined` and `null` values become `null`.
- `Date` objects are kept as dates.
- Other object values are kept as objects by default.
- When `resource.string` is enabled, non-Date object values are converted with `JSON.stringify`.

`resource` is a class with static flags:

```typescript
import { resource } from "mysql2-core"

resource.string = true
```

For example:

```ts
await db.execute(
  "INSERT INTO documents(data) VALUES (?)",
  [{ name: "John", age: 30 }]
)
```

With `resource.string = true`, the object is serialized using `JSON.stringify()`.

This is a process-wide setting. Enable it only when the application expects object parameters to be stored as JSON strings.

## Pool and connection management

```text
                    Executor
                       │
             ┌─────────┴─────────┐
             │                   │
            DB              Transaction         (interfaces of mysql2-core)
             │                   │
        PoolManager     PoolConnectionManager   (classes of mysql2-core)
             │                   │
           Pool            PoolConnection       (mysql2 library)
```

### `PoolManager`

`PoolManager` wraps a `mysql2` callback `Pool` and exposes the `DB` interface:

- `execute(sql, args?)` runs a statement and returns `affectedRows`.
- `executeBatch(statements, requireFirstAffected?)` executes a batch.
- `query<T>(sql, args?, map?, bools?)` returns rows.
- `queryOne<T>(...)` returns the first row or `null`.
- `executeScalar<T>(sql, args?)` returns the first column of the first row or `null`.
- `count(sql, args?)` returns a numeric scalar, or `0` when the scalar is `null`.
- `beginTransaction()` checks out a connection, starts a transaction, and returns a `PoolConnectionManager`.

### `PoolConnectionManager`

`PoolConnectionManager` implements `Transaction`. Its SQL methods operate on the same checked-out connection. A successful `commit()` or a `rollback()` releases that connection. The class guards against releasing the same connection more than once.

## PoolManager

`PoolManager` provides the `DB` implementation for a MySQL connection pool.

```ts
import { createPool } from "mysql2"
import { PoolManager} from "mysql2-core"

const pool = createPool({
  host: "localhost",
  database: "app",
  user: "root",
  password: "password"
})

const db = new PoolManager(pool)

interface User {
  id: number
  name: string
  status: string
}

const users = await db.query<User>(
  "select id, name from users where status = ?",
  ["ACTIVE"]
)

const affectedRows = await db.execute(
  {
    query: "update users set status = ? where id = ?",
    params: ["ACTIVE", 100]
  }
)
```

The MySQL driver identifier is:

```ts
db.driver
// "mysql"
```

Parameter placeholders are represented by:

```ts
db.param(0)
// "?"
```


### Execute SQL

`execute()` executes a parameterized statement and returns the affected-row count.

```ts
const affectedRows = await db.execute(
  "UPDATE users SET name = ? WHERE id = ?",
  ["Alice", 10]
)
```

### Query Rows

Use `query()` when multiple rows are expected.

```ts
const users = await db.query<User>(
  "SELECT id, name FROM users WHERE active = ?",
  [1]
)
```

The result is converted from MySQL's array-row representation into objects using the returned field metadata.

For example:

```sql
SELECT id, name FROM users
```

is represented as:

```ts
[
  { id: 1, name: "Alice" },
  { id: 2, name: "Bob" }
]
```

### Query One Row

`queryOne()` returns the first row or `null` when no row exists.

```ts
const user = await db.queryOne<User>(
  "SELECT id, name FROM users WHERE id = ?",
  [10]
)

if (!user) {
  // user does not exist
}
```

### Execute Scalar

`executeScalar()` is intended for queries that return a single scalar value.

It is particularly useful for queries such as:

```sql
SELECT COUNT(*)
SELECT MAX(id)
SELECT MIN(id)
```

Example:

```ts
const maxId = await db.executeScalar<number>(
  "SELECT MAX(id) FROM users"
)
```

Another example:

```ts
const username = await db.executeScalar<string>(
  "SELECT name FROM users WHERE id = ?",
  [10]
)
```

`executeScalar()` returns the first column of the first row.

If there is no row, it returns `null`.

### Count

`count()` is a convenience method for scalar count queries.

```ts
const total = await db.count(
  "SELECT COUNT(*) FROM users WHERE active = ?",
  [1]
)
```

The result is always a `number`.

If the scalar result is `null`, `count()` returns `0`.

## Transactions

Use `PoolManager.beginTransaction()` when several operations must share one transaction and connection:

```typescript
const tx = await db.beginTransaction()

try {
  await tx.execute(
    "update users set name = ? where id = ?",
    ["Alice", 100]
  )

  await tx.execute(
    "update user_audit set updated_at = ? where id = ?",
    [new Date(), 100]
  )

  await tx.commit() // release connection inside commit
} catch (err) {
  await tx.rollback() // release connection inside rollback
  throw err
}
```

`beginTransaction()` acquires a pool connection before starting the transaction. If starting the transaction fails, the implementation releases the connection and rejects.

The package also exports lower-level helpers for callers that manage a `PoolConnection` directly:

- `getConnection(pool)`
- `beginTransaction(connection)`
- `commit(connection)`
- `rollback(connection)`

The helper `commit(connection)` releases the connection after a successful commit. `rollback(connection)` releases it after the rollback callback, including when rollback reports an error.

## Batch execution

A batch is an array of `Statement` objects:

```typescript
const statements: Statement[] = [
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [1, "Alice"]
  },
  {
    query: "insert into users(id, name) values (?, ?)",
    params: [2, "Bob"]
  }
]

const affectedRows = await db.executeBatch(statements)
```

### `requireFirstAffected`

`executeBatch()` supports an optional `requireFirstAffected` flag:

```ts
await db.executeBatch(statements, true)
```

When `requireFirstAffected` is `true`, the first statement determines whether the remaining statements are executed.

If the first statement affects at least one row:

```text
statement 1
    │
    ├── rowCount > 0
    │
    ▼
statement 2
    ↓
statement 3
    ↓
...
```

If the first statement affects zero rows:

```text
statement 1
    │
    └── rowCount = 0
            ↓
       stop remaining statements
```

The batch still completes its transaction lifecycle.

For example:

```ts
const statements = [
  {
    query: "UPDATE users SET active = ? WHERE id = ?",
    params: [1, 10]
  },
  {
    query: "INSERT INTO audit_logs(user_id, action) VALUES (?, ?)",
    params: [10, "activate"]
  }
]

await db.executeBatch(statements, true)
```

This allows subsequent operations to depend on the first statement modifying at least one row.

### `executeBatch`


`executeBatch()` obtains a connection, runs the batch in a transaction, and releases the connection afterward.

```ts
import { executeBatch } from "mysql2-core"

const count = await executeBatch(
  pool,
  statements
)
```

Its lifecycle is:

```text
getConnection()
      │
      ▼
beginTransaction()
      │
      ▼
execute statements
      │
      ├── success ──► commit()
      │
      └── error ────► rollback()
      │
      ▼
connection.release()
```

The connection is released even when execution fails.

`executeBatch(pool, statements, requireFirstAffected?)` behaves as follows:

- An empty or missing statement array returns `0`.
- A single statement is executed directly.
- Multiple statements acquire a connection and are executed through `executeBatchConnectionTx`, which starts and commits a transaction.
- When `requireFirstAffected` is `true`, the first statement runs first. If it affects zero rows, the remaining statements are skipped.

### `executeBatchConnectionTx`

This function is the transaction-oriented batch helper for an already acquired `PoolConnection`. For multiple statements it starts a transaction, executes the statements, commits on success, and attempts rollback on error. The original execution error is preserved if rollback also fails.

### `executeBatchConnection`

This function executes a batch on an existing connection without starting or committing a transaction. The caller controls the connection and transaction lifecycle.

### Multiple Statements
enables batch optimization by combining multiple SQL statements into a single MySQL request. This reduces the number of application-to-database round trips for batch operations. When disabled, statements are executed individually within the same transaction.

`multipleStatements` is specifically a round-trip optimization.

It enables batch optimization by combining multiple SQL statements into a single MySQL request. This reduces the number of application-to-database round trips for batch operations. When disabled, statements are executed individually within the same transaction.
```text
multipleStatements = false

Application
   │
   ├── SQL 1 ──► MySQL
   ├── SQL 2 ──► MySQL
   ├── SQL 3 ──► MySQL
   │
   └── SQL 100 ─► MySQL

≈ 100 database round trips
```

versus:

```text
multipleStatements = true

Application
   │
   └── SQL 1; SQL 2; ...; SQL 100 ──► MySQL

≈ 1 database round trip
```

For a batch containing many relatively small statements, that can be a meaningful performance improvement.


Anyway, `multipleStatements` depends on the configuration in ConnectionString. So, I use `multipleStatements` as a global configuration.

Enable:

```ts
import { createPool } from "mysql2"
import { PoolManager, resource } from "mysql2-core"

const pool = createPool({
  host: "localhost",
  database: "app",
  user: "app_user",
  password: "secret",
  multipleStatements: true,
})

resource.multipleStatements = true

const db = new PoolManager(pool)
```

It gives you a simple deployment-level decision:

```text
Connection configuration
        │
        ▼
resource.multipleStatements
        │
        ├── false → individual execution
        │
        └── true  → combined batch execution
```

### Multiple-statement mode

By default, batch statements are executed one by one. When `resource.multipleStatements` is `true`, the implementation joins the SQL text into a single multi-statement query and flattens the statement parameter arrays:

```typescript
import { createPool } from "mysql2"
import { PoolManager, resource } from "mysql2-core"

const pool = createPool({
  host: "localhost",
  database: "app",
  user: "app_user",
  password: "secret",
  multipleStatements: true,
})

resource.multipleStatements = true

const db = new PoolManager(pool)
```

Both settings have a role: `Config.multipleStatements` enables multiple statements in the underlying MySQL connection, while `resource.multipleStatements` selects the combined-query execution path in this library. Setting only one does not enable the full behavior. Enable multi-statement execution only when required by the application.

### Multiple Statements

When:

```ts
resource.multipleStatements = true
```

the batch implementation can combine multiple SQL statements into a single MySQL query.

```ts
import { resource } from "mysql2-core"

resource.multipleStatements = true
```

Each statement is terminated with a semicolon when necessary, and parameters are flattened into a single parameter array.

### Duplicate-key errors

For errors returned by `execute` and the combined multi-statement execution path, MySQL duplicate-entry errors (`errno === 1062` and `code === "ER_DUP_ENTRY"`) are augmented with `error = "duplicate"`. The query helpers do not apply this transformation.


## Metadata and SQL generation

The package exports the metadata types and SQL builders from `src/metadata.ts` and `src/build.ts`.

### `Attribute` and `Attributes`

`Attributes` maps each application property to an `Attribute` description:

```typescript
import { Attributes } from "mysql2-core"

const userModel: Attributes = {
  id: {
    type: "string",
    column: "id",
    key: true,
  },
  username: {
    type: "string",
    column: "username",
  },
  dateOfBirth: {
    type: "datetime",
    column: "date_of_birth",
  },
  active: {
    type: "boolean",
    column: "active",
    true: 1,
    false: 0,
  },
  version: {
    type: "number",
    column: "version",
    version: true,
  },
}
```

Supported `DataType` values are:

`ObjectId`, `date`, `datetime`, `time`, `boolean`, `number`, `integer`, `string`, `text`, `object`, `array`, `binary`, `primitives`, `booleans`, `numbers`, `integers`, `strings`, `dates`, `datetimes`, and `times`.

The implementation uses these `Attribute` properties:

| Property | Behavior in the source |
|---|---|
| `name` | Set to the application property name by metadata/build helpers |
| `column` | Database column name; defaults to the property name |
| `type` | Used to identify boolean attributes for result conversion |
| `default` | Used by `buildToSave` when an object value is `null` or `undefined` |
| `key` | Marks a primary-key attribute for save/update SQL generation |
| `noinsert` | Excludes the attribute from insert columns |
| `noupdate` | Excludes the attribute from update assignments |
| `version` | Marks a version attribute used by the save builder |
| `ignored` | Excludes the attribute from generated save columns and metadata field lists |
| `true`, `false` | Values written for boolean attributes when building SQL |

`metadata(attrs)` derives primary-key attributes, boolean attributes, non-ignored fields, a database-column-to-property map when needed, and the version property. It also sets each attribute's `name` property in place.

### SQL Generation

#### Parameters

The default parameter builder returns `?`:

```ts
import { param, params } from "mysql2-core"

param(1)
// ?

params(3)
// ["?", "?", "?"]
```

A custom parameter builder can be supplied:

```ts
const buildParam = (i: number) => `$${i}`
```

This allows SQL generation to use a different parameter syntax when necessary.

### Statements

The library represents generated SQL as:

```ts
interface Statement {
  query: string
  params?: any[]
}
```

For example:

```ts
{
  query: "insert into users(id,name)values(?,?)",
  params: [1, "John"]
}
```


#### Boolean Values

Boolean values support both string and numeric representations.

The default representation is:

```text
true  → "1"
false → "0"
```

For example:

```ts
const attributes: Attributes = {
  active: {
    type: "boolean"
  }
}
```

The values are still passed through MySQL parameters.

Custom string values are supported:

```ts
const attributes: Attributes = {
  active: {
    type: "boolean",
    true: "Y",
    false: "N"
  }
}
```

Numeric values are supported as well:

```ts
const attributes: Attributes = {
  active: {
    type: "boolean",
    true: 1,
    false: 0
  }
}
```

Thus `Attribute.true` and `Attribute.false` can be either `string` or `number`.

#### Default Values

An attribute can define a default value:

```ts
const attributes: Attributes = {
  status: {
    type: "string",
    default: "active"
  }
}
```

When a value is not provided, the configured default can be used when constructing the insert statement.

#### Version

An attribute can be marked as a version field:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true
  },

  name: {
    type: "string"
  },

  version: {
    type: "integer",
    version: true
  }
}
```

When building a new record, the version field is initialized to `1`.

The source provides version-field identification and initialization; it does not implement a complete optimistic-locking mechanism.

#### Ignored Fields

Use `ignored` to exclude a property from persistence:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true
  },

  name: {
    type: "string"
  },

  temporaryValue: {
    ignored: true
  }
}
```

#### Insert and Update Controls

##### `noinsert`

Prevent an attribute from being included in an insert:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true,
    noinsert: true
  }
}
```

##### `noupdate`

Prevent an attribute from being included in duplicate-key updates:

```ts
const attributes: Attributes = {
  createdAt: {
    type: "datetime",
    noupdate: true
  }
}
```

#### Insert and Upsert

`buildToSave()` generates an `INSERT` statement when no key attributes are defined.

```sql
insert into users(name,active) values (?,?)
```

When one or more attributes are marked with `key: true`, the generated statement uses MySQL's duplicate-key update syntax:

```sql
insert into users(id,name) values (?,?)
on duplicate key update name = ?
```

For example:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true
  },

  name: {
    type: "string"
  }
}
```

This allows the same metadata to represent both insert and upsert behavior.

### `buildToSave`
`buildToSave` generates a MySQL statement from an object, table name, and metadata:

```typescript
import { buildToSave } from "mysql2-core"

const statement = buildToSave(
  {
    id: "user-001",
    username: "Ada",
    dateOfBirth: new Date("1990-01-01T00:00:00.000Z"),
  },
  "users",
  userModel,
)

const affectedRows = await db.execute(statement.query, statement.params)
// statement.query contains the generated SQL.
// statement.params contains the bound values.
```

The builder uses the following strategy:

1. It detects the configured primary keys.
2. If a primary-key value is missing (`null` or `undefined`), it treats the object as an insert candidate.
3. For an insert candidate, it generates `INSERT`; when primary-key metadata exists, it uses `INSERT IGNORE`.
4. When all configured primary-key values are present, it can generate `INSERT ... ON DUPLICATE KEY UPDATE` when there are insert columns and update assignments.
5. If there are update assignments but no insert columns, it generates an `UPDATE ... WHERE` statement using the primary keys.
6. A configured version attribute is initialized to `1` for inserts and incremented in the update assignment. On the builder's direct `UPDATE ... WHERE` path (when no insert columns are generated), a supplied numeric version is also included in the `WHERE` condition. The `INSERT ... ON DUPLICATE KEY UPDATE` path does not add a version predicate.

Additional rules in the implementation:

- `ignored` and `noinsert` attributes are omitted from insert columns.
- `ignored`, `key`, and `noupdate` attributes are omitted from update assignments.
- A configured default is substituted when the object value is nullish.
- Empty strings and numeric values are written into the SQL text as literals; other non-boolean values use `?` parameters.
- Boolean values use the attribute's configured `true`/`false` values, defaulting to `1`/`0`.
- A version column is added to insert columns when it is configured but was not supplied as an ordinary insert value.

`buildToSave` returns a `Statement` with an empty `query` when there is no operation to generate.

### Build a batch of save statements

```typescript
import { buildToSaveBatch } from "mysql2-core"

const statements = buildToSaveBatch(users, "users", userModel)
const affectedRows = await db.executeBatch(statements)
```

`buildToSaveBatch` applies `buildToSave` to each object and omits statements whose generated query is empty.

### Placeholder helpers

- `param(i)` returns `?`.
- `params(length, from?)` returns an array of `?` placeholders.
- `toString(number)` returns the finite number as a string, or `"null"` for `NaN` and infinite values.

The builders accept a custom `buildParam` callback, although the default MySQL implementation uses `?` placeholders.


## Result mapping and boolean conversion

### Column-to-property mapping

The package supports `StringMap`, a mapping from source column/key names to destination property names:

```typescript
const users = await db.query<User>(
  "select user_id, user_name from users",
  [],
  {
    user_id: "id",
    user_name: "name"
  }
)
```

The result becomes:

```ts
[
  { id: 1, name: "Alice" },
  { id: 2, name: "Bob" }
]
```

The `map` argument is passed through `handleResults`, which applies `mapArray` to the query result. `map`, `mapArray`, and `mapOne` are also exported as standalone helpers.

### Boolean conversion

Pass boolean attribute metadata to `query` or `queryOne`:

```typescript
import { Attribute } from "mysql2-core"

const bools: Attribute[] = [
  { name: "active", type: "boolean", true: 1 },
]

const users = await db.query<User>(
  "select user_id, user_name, active from users",
  [],
  {
    user_id: "id",
    user_name: "name"
  }
  bools,
)
```

The raw data is:

```ts
[
  { user_id: 1, user_name: "Alice", active: 1 },
  { user_id: 2, user_name: "Bob", active: 1 }
]
```

The result becomes:

```ts
[
  { id: 1, name: "Alice", active: true },
  { id: 2, name: "Bob", active: true }
]
```

For each configured field:

- Existing boolean values and `null`/`undefined` are left unchanged.
- Without a custom `true` value, `"1"`, `"T"`, `"Y"`, `"true"`, and `"on"` are converted to `true`; other non-null values become `false`.
- With a custom `true` value, the implementation compares the field value to that value using loose equality.

The `false` metadata value is used by SQL generation when writing booleans; `handleBool` does not consult it when reading results.

### Other mapping helpers

- `handleResults(rows, map?, bools?)`
- `handleBool(objects, bools)`
- `map(object, map?)`
- `mapArray(results, map?)`
- `mapOne(result, map?)`
- `buildMap(attributes)`
- `select(table, attributes)`

`buildMap` derives a lowercase database-column-to-property map from the supplied `Attributes`. `select` builds a basic `SELECT column1,column2 FROM table` statement from all configured attributes; it does not filter out attributes marked `ignored`.


## Dynamic SQL Field Helpers

### `getFields()`

`getFields()` optionally filters a requested field list against an allowed list.

```ts
const fields = getFields(
  ["id", "name", "invalid"],
  ["id", "name", "email"]
)
```

The resulting fields are:
```text
id
name
```

### `buildFields()`

`buildFields()` produces a comma-separated SQL field list.

```ts
const sqlFields = buildFields(
  ["id", "name", "invalid"],
  ["id", "name", "email"]
)
```

Result:

```text
id,name
```

When no valid fields are available, `buildFields()` returns:

```text
*
```

Dynamic field names should still come from trusted or validated input because SQL parameters cannot be used for identifiers.

```ts
SELECT ${buildFields(fields, allowedFields)}
FROM users
```
For example:
```ts
SELECT ${buildFields(["id", "name", "password", "status"], ["id", "name", "status"])}
FROM users
```

returns:

```ts
SELECT id, name, status
FROM users
```

### `getMapField()`

`getMapField()` returns a mapped field name when a mapping exists:

```ts
const field = getMapField(
  "user_id",
  {
    user_id: "id"
  }
)
```

Result:

```text
id
```

---

## Error Handling

Database errors are passed through `buildError()`.

MySQL duplicate-key errors matching:

```text
errno = 1062
code = ER_DUP_ENTRY
```

are additionally marked with:

```ts
error = "duplicate"
```

This allows application code to identify duplicate-key errors without depending entirely on the MySQL error code.

Example:

```ts
try {
  await db.execute(
    "INSERT INTO users(email) VALUES (?)",
    ["john@example.com"]
  )
} catch (err: any) {
  if (err.error === "duplicate") {
    // duplicate record
  }

  throw err
}
```

## Writers

The package provides three metadata-driven writer classes. They use `metadata`, `buildToSave`, and `buildToSaveBatch` internally.

### `MySQLWriter<T>`

Writes one object at a time:

```typescript
import { MySQLWriter } from "mysql2-core"

const writer = new MySQLWriter<User>(pool, "users", userModel)

const affectedRows = await await writer.write({
  id: 1,
  name: "John",
  active: true
})
```

Constructor arguments:

1. `pool`: a `Pool` or `PoolConnection`.
2. `table`: target table name.
3. `userModel`: object-to-column metadata.
4. `oneIfSuccess?`: when `true`, the result is normalized to `1` for any positive affected-row count, otherwise `0`.
5. `map?`: optional object transformation before SQL generation.
6. `buildParam?`: optional placeholder builder; defaults to `?`.

A falsy object or an empty generated statement returns `0`.

The operation is:

```text
write()
  │
  ├── map()
  │
  ▼
buildToSave()
  │
  ▼
execute()
```

#### Mapping

A mapping function can transform the object before the SQL statement is created:

```ts
const writer = new MySQLWriter(
  pool,
  "users",
  userModel,
  false,
  (user) => ({
    ...user,
    name: user.name.trim()
  })
)
```

#### `oneIfSuccess`

When `oneIfSuccess` is enabled, the result is normalized to `0` or `1`:

```ts
const writer = new MySQLWriter(
  pool,
  "users",
  userModel,
  true
)
```

The result becomes:

```text
0 → zero affected rows
1 → one or more affected rows
```

### `BufferedBatchWriter<T>`

Buffers objects and flushes when the configured number of items is reached:

```typescript
import { BufferedBatchWriter } from "mysql2-core"

const users = [
  { id: 1, name: "alice", active: true },
  { id: 2, name: "bob", active: true },
]

const writer = new BufferedBatchWriter<User>(
  pool,
  "users",
  userModel,
  500, // buffer size; default is 1000
)

for (const user of users) {
  await writer.write(user)
}

// Flush the remaining items after the loop.
await writer.flush()
```

`write` returns `0` while the buffer is below its threshold. When the threshold is reached, it calls `flush()` and returns the batch's affected-row count. Call `flush()` at the end of the producer to persist any remaining items.

An optional map function transforms each object before it is buffered. The buffer is cleared after a successful flush; when batch execution rejects, the current buffer is not cleared by the success handler.


The default size is `1000`.

The execution flow is:

```text
write()
   │
   ▼
buffer
   │
   ├── buffer < size ──► wait
   │
   └── buffer >= size
             │
             ▼
           flush()
             │
             ▼
      buildToSaveBatch()
             │
             ▼
        executeBatch()
```

The final buffered records must be flushed explicitly:

```ts
await writer.flush()
```

### `BatchWriter<T>`

Writes an array of objects immediately as a batch:

```typescript
import { BatchWriter } from "mysql2-core"

const users = [
  { id: 1, name: "alice", active: true },
  { id: 2, name: "bob", active: true },
]

const writer = new BatchWriter<User>(pool, "users", userModel)
const affectedRows = await writer.write(users)
```

The objects are converted into multiple statements using `buildToSaveBatch()` and executed by the batch execution layer.

An optional map function is applied to each object before statements are generated. An empty array returns `0`.

## Streaming export

The library provides two streaming export classes built on the event-based `mysql2` `Connection` API. They execute a query and process rows from the driver's result stream rather than first collecting all rows into an array.

Both classes pause and resume the connection while each row is formatted and written. They can map database column names to application property names through optional `Attributes` and can report progress at a configurable interval (default `10000` rows).

### `Exporter<T>`

`Exporter` accepts callback functions directly:

```typescript
import { Exporter, Statement } from "mysql2-core"
import { Connection } from "mysql2"

const exporter = new Exporter<User>(
  connection,
  "users.csv",
  async (): Promise<Statement> => ({
    query: "select id, username from users",
  }),
  (user) => `${user.id},${user.username}\n`,
  (chunk) => fileWriter.write(chunk),
  (callback) => fileWriter.end(callback),
  userModel,
  (message) => logger.info(message),
  10000,
)

const exportedRows = await exporter.export()
```

Constructor arguments are the MySQL `Connection`, output filename (used in progress messages), asynchronous query builder, row formatter, chunk writer, writer end callback, optional attributes, optional progress logger, and progress interval.

### `ExportService<T>`

`ExportService` uses small interfaces for its collaborators:

```typescript
export interface QueryBuilder {
  build(ctx?: any): Promise<Statement>
}

export interface Formatter<T> {
  format(row: T): string
}

export interface FileWriter {
  write(chunk: string): boolean
  flush?(cb?: () => void): void
  end?(cb?: () => void): void
}
```

Example:

```typescript
import { ExportService } from "mysql2-core"

const service = new ExportService<User>(
  connection,
  "users.csv",
  queryBuilder,
  formatter,
  fileWriter,
  userModel,
  (message) => logger.info(message),
)

const exportedRows = await service.export({ active: true })
```

When export finishes, `ExportService` calls `writer.end()` when available; otherwise it calls `writer.flush()` when available.

**Connection ownership:** both exporters call `connection.end()` after a successful stream completion. Pass a connection dedicated to the export operation; do not expect to reuse that connection afterwards.

**Backpressure and error behavior:** the implementation pauses/resumes the MySQL connection while handling each row, but it does not use the boolean return from `FileWriter.write` or the injected writer callback to wait for downstream drain events. It records stream errors and rejects the export Promise when the stream ends with an error. Applications with writers that require explicit backpressure handling should account for that outside these classes.

## Health checks

`MySQLChecker` implements the exported `HealthChecker` interface and uses a `mysql2/promise` `Pool`:

```typescript
import { MySQLChecker } from "mysql2-core"
import { createPool } from "mysql2"

const pool = createPool({
  host: "localhost",
  database: "app",
  user: "app_user",
  password: "secret",
})

const checker = new MySQLChecker(pool.promise(), "mysql", 4500)
const health = await checker.check()
```

Example response

```json
{
  "status": "UP",
  "details": {
    "mysql": {
      "status": "UP"
    }
  }
}
```

`check()` runs `SELECT 1` and returns an object containing:

- `name`: configured service name, defaulting to `"mysql"`.
- `healthy`: `true` when the query succeeds, otherwise `false`.
- `timestamp`: current ISO timestamp.
- `latency`: elapsed milliseconds.
- `error`: on failure, an object containing the error `message` and `code`.

The timeout defaults to `4500` milliseconds. The checker races the query against a timeout Promise; it does not cancel the underlying query when the timeout wins.


Perfect for

- Kubernetes
- Docker
- Load Balancers
- Monitoring

## Other utilities

### `StringAdapter`

`StringAdapter` provides a simple prefix-search and insert-ignore adapter for a configured table and column:

```typescript
import { StringAdapter } from "mysql2-core"

const adapter = new StringAdapter(pool, "tags", "name")
const suggestions = await adapter.load("ty", 20)
const inserted = await adapter.save(["typescript", "mysql"])
```

- `load(key, max)` selects values with `LIKE key%`, orders by the configured column, and applies the supplied limit.
- `save(values)` inserts values using `INSERT IGNORE`; an empty list returns `0`.

`StringRepository` and `StringService` are exported aliases of `StringAdapter`.

### `select`

`select(table, attrs)` creates a simple SELECT statement using each attribute's configured `column`, or its property name when `column` is absent.

## Configuration and behavior notes

1. **Use trusted SQL identifiers.** Table names and column names are interpolated into generated SQL. Metadata, table names, column names, and the `StringAdapter` table/column/limit inputs should be controlled by application code, not untrusted request values. Parameterize data values.
2. **Understand the two multi-statement flags.** `Config.multipleStatements` configures the MySQL driver; `resource.multipleStatements` selects the library's combined-batch path. They are separate settings.
3. **Know which API uses which driver style.** Pool execution and transaction management use callback-based `mysql2` pools/connections wrapped in Promises. `MySQLChecker` uses a `mysql2/promise` pool. Exporters use a callback-based `mysql2` `Connection`.
4. **Use a dedicated export connection.** Both exporters close their connection after successful completion.
5. **Flush buffered writes.** `BufferedBatchWriter` does not automatically flush a partial buffer at the end of input; call `flush()` explicitly.
6. **Treat resource flags as global settings.** `resource.string` and `resource.multipleStatements` are static properties that affect the process, not an individual pool or manager.
7. **Be aware of the package manifest.** The supplied `package.json` lists `mysql2` as a development dependency although the runtime source imports it. Declare `mysql2` directly in applications using this package.
8. **The source package is TypeScript-first.** `package.json` points `main` to `./lib/index.js` and `types` to `./src/index.ts`; `build:lib` runs `tsc`, and `clean:lib` removes the generated `lib` directory.

## Public API reference

The package's `src/index.ts` re-exports everything from `src/build.ts` and `src/metadata.ts`, and exports the following MySQL-specific API.

### Pool and transaction management

- `Config`
- `createPool`
- `getConnection`
- `beginTransaction`
- `commit`
- `rollback`
- `PoolManager`
- `PoolConnectionManager`
- `resource`

### SQL execution and batching

- `execute`
- `query`
- `queryOne`
- `executeScalar`
- `count`
- `executeBatch`
- `executeBatchConnectionTx`
- `executeBatchConnection`
- `toArray`

### Result mapping and field helpers

- `handleResults`
- `handleBool`
- `formatData`
- `map`
- `mapArray`
- `mapOne`
- `buildMap`
- `getFields`
- `buildFields`
- `getMapField`
- `isEmpty`
- `select`

### Writers and adapters

- `StringAdapter`
- `StringRepository` (alias)
- `StringService` (alias)
- `MySQLWriter<T>`
- `BufferedBatchWriter<T>`
- `BatchWriter<T>`

### Export and health check

- `AnyMap`
- `HealthChecker`
- `MySQLChecker`
- `SimpleMap`
- `Formatter<T>`
- `FileWriter`
- `QueryBuilder`
- `Exporter<T>`
- `ExportService<T>`

### SQL builders and metadata re-exports

From `src/build.ts`:

- `param`
- `params`
- `Metadata`
- `metadata`
- `buildToSave`
- `buildToSaveBatch`
- `toString`

From `src/metadata.ts`:

- `StringMap`
- `Statement`
- `Executor`
- `Transaction`
- `DB`
- `DataType`
- `Attribute`
- `Attributes`

---

## Example

A simple repository-style implementation can be built on top of `DB`:

```ts
import { DB } from "mysql2-core"

export interface User {
  id: number
  name: string
  active: boolean
}

export class UserRepository {
  constructor(private readonly db: DB) {}

  findById(id: number): Promise<User | null> {
    return this.db.queryOne<User>(
      "SELECT id, name, active FROM users WHERE id = ?",
      [id],
      undefined,
      [
        {
          name: "active"
        }
      ]
    )
  }
  countActive(): Promise<number> {
    return this.db.count(
      "SELECT COUNT(*) FROM users WHERE active = ?",
      [1]
    )
  }
  createUser(user: User): Promise<number> {
    return this.db.execute(
      "insert into users (id, name, active) values (?, ?, ?)",
      [user.id, user.name, user.active ? 1 : 0]
    )
  }
  updateName(id: number, name: string): Promise<number> {
    return this.db.execute(
      "UPDATE users SET name = ? WHERE id = ?",
      [name, id]
    )
  }
}
```

### Other examples
- [sql-modular-sample](https://github.com/source-code-template/sql-modular-sample): RESI API with express and MySQL
- [mysql-export-csv-sample](https://github.com/typescript-sample/mysql-export-csv-sample): A batch job to export data from MySQL to a CSV file
- [mysql-export-sample](https://github.com/typescript-sample/mysql-export-sample): A batch job to export data from MySQL to a fixed-length file
- [import-csv-sample](https://github.com/typescript-sample/import-csv-sample): A batch job to import data into MySQL from a CSV file
- [import-sample](https://github.com/typescript-sample/import-sample): A batch job to import data into MySQL from a fixed-length file


## Ecosystem
[`mysql2-core`](https://www.npmjs.com/package/mysql2-core) can work with [`sql-core`](https://www.npmjs.com/package/sql-core) and [`query-mappers`](https://www.npmjs.com/package/query-mappers). They separate responsibilities into independent layers.

* SQL generation belongs to [`sql-core`](https://www.npmjs.com/package/sql-core)
* Object mapping belongs to [`query-mappers`](https://www.npmjs.com/package/query-mappers)
* MySQL execution belongs to [`mysql2-core`](https://www.npmjs.com/package/mysql2-core)

This architecture keeps applications lightweight, modular, and easy to maintain.

```text
 Application
      │
      ▼
 Repository (sql-core)
      │
      ▼
 mysql2-core
      │
      ▼
    MySQL
```

### Responsibilities

| Package                                                        | Responsibility                                                      |
|----------------------------------------------------------------|---------------------------------------------------------------------|
| [`mysql2-core`](https://www.npmjs.com/package/mysql2-core)     | MySQL execution, repositories, writers, streaming, health checks    |
| [`sql-core`](https://www.npmjs.com/package/sql-core)           | Database-independent repositories, CRUD, SQL builders, transactions |
| [`query-mappers`](https://www.npmjs.com/package/query-mappers) | Maps database rows to TypeScript models                             |

## License

MIT License

# mysql2-core

A lightweight TypeScript database abstraction for [mysql2](https://www.npmjs.com/package/mysql2), which has 4 main parts:
- A unified API for connection pools, transactions, SQL execution, queries, result mapping, batch execution, and common database utilities.
- Utilities for building and executing MySQL statements with [`mysql2`](https://www.npmjs.com/package/mysql2).
- A metadata-driven persistence layer with support for single records, batch operations, buffered streaming writes, transactions, and configurable value mapping.
- Health check
### Example
- [sql-modular-sample](https://github.com/source-code-template/sql-modular-sample): RESI API with express and MySQL

## Features

* MySQL connection pool management through `mysql2`
* Unified `Executor` abstraction for database operations
* Transaction support with automatic connection release
* Batch SQL execution
* Optional transactional batch execution
* Scalar and single-row queries
* Result-field mapping
* Boolean value conversion
* Dynamic SQL field helpers
* Support for JSON/string conversion of object parameters
* MySQL duplicate-key error normalization
* Compatible APIs for both `Pool` and `PoolConnection`

## Installation

```bash
npm install mysql2 mysql2-core
```

## Architecture

`mysql2-core` separates database operations from the underlying MySQL connection implementation.

```text
                    Executor
                       │
             ┌─────────┴─────────┐
             │                   │
            DB              Transaction
             │                   │
        PoolManager     PoolConnectionManager
             │                   │
           Pool            PoolConnection
```

### DB and Transaction

`Executor` defines the common database operations:

```ts
interface Executor {
  driver: string
  param(i: number): string
  execute(sql: string, args?: any[], ctx?: any): Promise<number>
  executeBatch(statements: Statement[], requireFirstAffected?: boolean, ctx?: any): Promise<number>
  query<T>(sql: string, args?: any[], map?: StringMap, bools?: Attribute[], ctx?: any): Promise<T[]>
  queryOne<T>(sql: string, args?: any[], map?: StringMap, bools?: Attribute[], ctx?: any): Promise<T | null>
  executeScalar<T>(sql: string, args?: any[], ctx?: any): Promise<T | null>
  count(sql: string, args?: any[], ctx?: any): Promise<number>
}
```

A **transaction** extends the same interface:

```ts
interface Transaction extends Executor {
  commit(): Promise<void>
  rollback(): Promise<void>
}
```

A database implementation can start a transaction through:

```ts
interface DB extends Executor {
  beginTransaction(): Promise<Transaction>
}
```

This makes application-level persistence code independent from the concrete MySQL connection implementation.


## SQL Parameters

The default MySQL parameter builder returns:

```ts
export function param(i: number): string {
  return "?"
}
```

The index is provided to support custom parameter syntaxes.

For example:

```ts
const buildParam = (i: number) => `$${i}`
```

This allows the SQL generation layer to be reused by implementations that require different placeholder conventions.

## Metadata

The persistence helpers use `Attributes` to describe database fields:

```ts
const attributes = {
  id: {
    key: true,
    type: "integer",
  },
  name: {
    type: "string",
  },
  active: {
    type: "boolean",
    true: 1,
    false: 0,
  },
}
```

An attribute can define:

```ts
export interface Attribute {
  name?: string
  column?: string
  type?: DataType
  default?: string | number | Date | boolean
  key?: boolean
  noinsert?: boolean
  noupdate?: boolean
  version?: boolean
  ignored?: boolean
  true?: string | number
  false?: string | number
}
```

### Attribute options

| Option     | Description                                                                 |
| ---------- | --------------------------------------------------------------------------- |
| `key`      | Marks the field as a key used to determine whether an object can be updated |
| `column`   | Database column name when it differs from the object property               |
| `default`  | Default value used when the object property is `null` or `undefined`        |
| `noinsert` | Excludes the field from generated `INSERT` statements                       |
| `noupdate` | Excludes the field from generated update expressions                        |
| `ignored`  | Excludes the field from persistence                                         |
| `version`  | Initializes the field to `1` when inserting                                 |
| `true`     | Database value used when a boolean is `true`                                |
| `false`    | Database value used when a boolean is `false`                               |
| `type`     | Describes the data type and supports metadata consumers                     |

## Using `PoolManager`

`PoolManager` provides the `DB` implementation for a MySQL connection pool.

```ts
import { createPool } from "mysql2"
import { PoolManager} from "mysql2-core"

const pool = createPool({
  host: "localhost",
  database: "app",
  user: "root",
  password: "password"
})

const db = new PoolManager(pool)

interface User {
  id: number
  name: string
  status: string
}

const users = await db.query<User>(
  "select id, name from users where status = ?",
  ["ACTIVE"]
)

const affectedRows = await db.execute(
  {
    query: "update users set status = ? where id = ?",
    params: ["ACTIVE", 100]
  }
)
```

The MySQL driver identifier is:

```ts
db.driver
// "mysql"
```

Parameter placeholders are represented by:

```ts
db.param(0)
// "?"
```

## Execute SQL

`execute()` executes a parameterized statement and returns the affected-row count.

```ts
const affectedRows = await db.execute(
  "UPDATE users SET name = ? WHERE id = ?",
  ["John", 10]
)
```

For an `INSERT`, the returned value is the number of affected rows reported by MySQL.

## Query Rows

Use `query()` when multiple rows are expected.

```ts
const users = await db.query<User>(
  "SELECT id, name FROM users WHERE active = ?",
  [1]
)
```

The result is converted from MySQL's array-row representation into objects using the returned field metadata.

For example:

```sql
SELECT id, name FROM users
```

is represented as:

```ts
[
  {
    id: 1,
    name: "Alice"
  },
  {
    id: 2,
    name: "Bob"
  }
]
```

## Query One Row

`queryOne()` returns the first row or `null` when no row exists.

```ts
const user = await db.queryOne<User>(
  "SELECT id, name FROM users WHERE id = ?",
  [10]
)

if (!user) {
  // user does not exist
}
```

## Execute Scalar

`executeScalar()` is intended for queries that return a single scalar value.

It is particularly useful for queries such as:

```sql
SELECT COUNT(*)
SELECT MAX(id)
SELECT MIN(id)
```

Example:

```ts
const maxId = await db.executeScalar<number>(
  "SELECT MAX(id) FROM users"
)
```

Another example:

```ts
const username = await db.executeScalar<string>(
  "SELECT name FROM users WHERE id = ?",
  [10]
)
```

`executeScalar()` returns the first column of the first row.

If there is no row, it returns `null`.

## Count

`count()` is a convenience method for scalar count queries.

```ts
const total = await db.count(
  "SELECT COUNT(*) FROM users WHERE active = ?",
  [1]
)
```

The result is always a `number`.

If the scalar result is `null`, `count()` returns `0`.

## Transactions

Create a transaction with:

```ts
const tx = await db.beginTransaction()

try {
  await tx.execute(
    "UPDATE accounts SET balance = balance - ? WHERE id = ?",
    [100, 1]
  )

  await tx.execute(
    "UPDATE accounts SET balance = balance + ? WHERE id = ?",
    [100, 2]
  )

  await tx.commit() // release connection inside commit
} catch (err) {
  await tx.rollback() // release connection inside rollback
  throw err
}
```

`PoolManager.beginTransaction()` obtains a connection from the pool, starts a MySQL transaction, and returns a `PoolConnectionManager`.

The connection is released when `commit()` or `rollback()` completes.

The transaction manager also protects against releasing the same connection more than once.

## Batch Execution

Statements are represented by:

```ts
interface Statement {
  query: string
  params?: any[]
}
```

Example:

```ts
const statements = [
  {
    query: "UPDATE users SET active = ? WHERE id = ?",
    params: [1, 10]
  },
  {
    query: "INSERT INTO logs(user_id, action) VALUES (?, ?)",
    params: [10, "activate"]
  }
]

const affectedRows = await db.executeBatch(statements)
```

For multiple statements, the pool-level `executeBatch()` obtains a connection and executes the batch inside a transaction.

The connection is released after completion.

## `requireFirstAffected`

`executeBatch()` supports an optional `requireFirstAffected` flag:

```ts
await db.executeBatch(statements, true)
```

When `requireFirstAffected` is `true`, the first statement determines whether the remaining statements are executed.

If the first statement affects at least one row:

```text
statement 1
    │
    ├── rowCount > 0
    │
    ▼
statement 2
    ↓
statement 3
    ↓
...
```

If the first statement affects zero rows:

```text
statement 1
    │
    └── rowCount = 0
            ↓
       stop remaining statements
```

The batch still completes its transaction lifecycle.

For example:

```ts
const statements = [
  {
    query: "UPDATE users SET active = ? WHERE id = ?",
    params: [1, 10]
  },
  {
    query: "INSERT INTO audit_logs(user_id, action) VALUES (?, ?)",
    params: [10, "activate"]
  }
]

await db.executeBatch(statements, true)
```

This allows subsequent operations to depend on the first statement modifying at least one row.

## Multiple Statements

When:

```ts
resource.multipleStatements = true
```

the batch implementation can combine multiple SQL statements into a single MySQL query.

```ts
import { resource } from "mysql2-core"

resource.multipleStatements = true
```

Each statement is terminated with a semicolon when necessary, and parameters are flattened into a single parameter array.

---

## Direct Connection Operations

The library also exposes functions that work directly with a `Pool` or `PoolConnection`.

```ts
import {
  execute,
  query,
  queryOne,
  executeScalar,
  count
} from "mysql2-core"
```

Example:

```ts
const rows = await query<User>(
  pool,
  "SELECT id, name FROM users"
)
```

For a transaction connection:

```ts
const rows = await query<User>(
  connection,
  "SELECT id, name FROM users"
)
```

## Connection and Transaction helpers

The library exposes transaction helpers:

```ts
import { beginTransaction, commit, rollback } from "mysql2-core"
```

Example:

```ts
const connection = await getConnection(pool)

try {
  await beginTransaction(connection)

  await execute(
    connection,
    "insert into users(name) values(?)",
    ["John"]
  )

  await commit(connection) // release connection inside commit
} catch (err) {
  await rollback(connection) // release connection inside rollback
  throw err
}
```

---

## Result Mapping

`query()` accepts a field mapping:

```ts
const users = await db.query<User>(
  "SELECT user_id, user_name FROM users",
  [],
  {
    user_id: "id",
    user_name: "name"
  }
)
```

The result becomes:

```ts
[
  { id: 1, name: "Alice" },
  { id: 2, name: "Bob" }
]
```

The mapping is performed by `mapArray()`.

## Boolean Conversion

Boolean fields can be converted using `Attribute`.

```ts
const users = await db.query<User>(
  "SELECT id, active FROM users",
  [],
  undefined,
  [
    {
      name: "active"
    }
  ]
)
```

Without an explicit `true` value, the following values are interpreted as `true`:

```text
1
T
Y
true
on
```

Other non-null values are interpreted as `false`.

A custom true value can also be provided:

```ts
[
  {
    name: "active",
    true: "Y"
  }
]
```

## Parameter Conversion

Parameters are normalized by `toArray()`.

`undefined` and `null` are converted to SQL `NULL` parameters.

`Date` values are preserved as `Date` instances.

Objects can optionally be converted to JSON strings:

```ts
resource.string = true
```

For example:

```ts
await db.execute(
  "INSERT INTO documents(data) VALUES (?)",
  [{ name: "John" }]
)
```

With `resource.string = true`, the object is serialized using `JSON.stringify()`.

---

## Dynamic SQL Field Helpers

### `getFields()`

`getFields()` optionally filters a requested field list against an allowed list.

```ts
const fields = getFields(
  ["id", "name", "invalid"],
  ["id", "name", "email"]
)
```

The resulting fields are:
```text
id
name
```

### `buildFields()`

`buildFields()` produces a comma-separated SQL field list.

```ts
const sqlFields = buildFields(
  ["id", "name", "invalid"],
  ["id", "name", "email"]
)
```

Result:

```text
id,name
```

When no valid fields are available, `buildFields()` returns:

```text
*
```

Dynamic field names should still come from trusted or validated input because SQL parameters cannot be used for identifiers.

```ts
SELECT ${buildFields(fields, allowedFields)}
FROM users
```
For example:
```ts
SELECT ${buildFields(["id", "name", "password", "status"], ["id", "name", "status"])}
FROM users
```

returns:

```ts
SELECT id, name, status
FROM users
```

### `getMapField()`

`getMapField()` returns a mapped field name when a mapping exists:

```ts
const field = getMapField(
  "user_id",
  {
    user_id: "id"
  }
)
```

Result:

```text
id
```

---

## Error Handling

Database errors are passed through `buildError()`.

MySQL duplicate-key errors matching:

```text
errno = 1062
code = ER_DUP_ENTRY
```

are additionally marked with:

```ts
error = "duplicate"
```

This allows application code to identify duplicate-key errors without depending entirely on the MySQL error code.

Example:

```ts
try {
  await db.execute(
    "INSERT INTO users(email) VALUES (?)",
    ["john@example.com"]
  )
} catch (err: any) {
  if (err.error === "duplicate") {
    // duplicate record
  }

  throw err
}
```

## API Overview

### Interfaces

```text
StringMap
Statement
Executor
Transaction
DB
Attribute
Attributes
Config
```

### Classes

```text
resource
PoolManager
PoolConnectionManager
```

### Main functions

```text
createPool()
getConnection()
beginTransaction()
commit()
rollback()

execute()
executeBatch()
executeBatchConnectionTx()
executeBatchConnection()

query()
queryOne()
executeScalar()
count()

toArray()
handleResults()
handleBool()
formatData()
mapArray()

getFields()
buildFields()
getMapField()
```

## Example

A simple repository-style implementation can be built on top of `DB`:

```ts
import { DB } from "mysql2-core"

export interface User {
  id: number
  name: string
  active: boolean
}

export class UserRepository {
  constructor(private readonly db: DB) {}

  findById(id: number): Promise<User | null> {
    return this.db.queryOne<User>(
      "SELECT id, name, active FROM users WHERE id = ?",
      [id],
      undefined,
      [
        {
          name: "active"
        }
      ]
    )
  }
  countActive(): Promise<number> {
    return this.db.count(
      "SELECT COUNT(*) FROM users WHERE active = ?",
      [1]
    )
  }
  createUser(user: User): Promise<number> {
    return this.db.execute(
      "insert into users (id, name, active) values (?, ?, ?)",
      [user.id, user.name, user.active ? 1 : 0]
    )
  }
  updateName(id: number, name: string): Promise<number> {
    return this.db.execute(
      "UPDATE users SET name = ? WHERE id = ?",
      [name, id]
    )
  }
}
```

## SQL Builder

The library is built around three main concepts:

```text
Attributes
    │
    ▼
SQL Builder
    │
    ▼
Statement
    │
    ▼
 mysql2
```

The high-level writers build on top of this:

```text
                   mysql2-core
                       │
          ┌────────────┼────────────┐
          │            │            │
       Writer       BatchWriter   StreamWriter
          │            │            │
          └────────────┴────────────┘
                       │
                 SQL / Execution
```

It is intentionally a small persistence utility rather than a full ORM.

## Attributes

The persistence mapping is described using `Attributes`.

```ts
import type { Attributes } from "mysql2-core"

const attributes: Attributes = {
  id: {
    type: "integer",
    key: true
  },

  name: {
    type: "string"
  },

  active: {
    type: "boolean"
  }
}
```

An `Attribute` supports:

| Property   | Description                             |
| ---------- | --------------------------------------- |
| `column`   | Database column name                    |
| `type`     | Declared data type                      |
| `default`  | Default value                           |
| `key`      | Marks a key attribute                   |
| `noinsert` | Excludes the attribute from inserts     |
| `noupdate` | Excludes the attribute from updates     |
| `version`  | Marks the version attribute             |
| `ignored`  | Excludes the attribute from persistence |
| `true`     | Value used when a boolean is `true`     |
| `false`    | Value used when a boolean is `false`    |

The supported `DataType` values include:

```text
ObjectId
date
datetime
time
boolean
number
integer
string
text
object
array
binary
primitives
booleans
numbers
integers
strings
dates
datetimes
times
```

## Column Mapping

A property can use a different database column name.

```ts
const attributes: Attributes = {
  userId: {
    column: "user_id",
    type: "integer",
    key: true
  },

  firstName: {
    column: "first_name",
    type: "string"
  }
}
```

This maps:

```text
userId     → user_id
firstName  → first_name
```

## SQL Generation

### Parameters

The default parameter builder returns `?`:

```ts
import { param, params } from "mysql2-core"

param(1)
// ?

params(3)
// ["?", "?", "?"]
```

A custom parameter builder can be supplied:

```ts
const buildParam = (i: number) => `$${i}`
```

This allows SQL generation to use a different parameter syntax when necessary.

### Statements

The library represents generated SQL as:

```ts
interface Statement {
  query: string
  params?: any[]
}
```

For example:

```ts
{
  query: "insert into users(id,name)values(?,?)",
  params: [1, "John"]
}
```

## Insert and Upsert

`buildToSave()` generates an `INSERT` statement when no key attributes are defined.

```sql
insert into users(name,active) values (?,?)
```

When one or more attributes are marked with `key: true`, the generated statement uses MySQL's duplicate-key update syntax:

```sql
insert into users(id,name) values (?,?)
on duplicate key update name = ?
```

For example:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true
  },

  name: {
    type: "string"
  }
}
```

This allows the same metadata to represent both insert and upsert behavior.

## Boolean Values

Boolean values support both string and numeric representations.

The default representation is:

```text
true  → "1"
false → "0"
```

For example:

```ts
const attributes: Attributes = {
  active: {
    type: "boolean"
  }
}
```

The values are still passed through MySQL parameters.

Custom string values are supported:

```ts
const attributes: Attributes = {
  active: {
    type: "boolean",
    true: "Y",
    false: "N"
  }
}
```

Numeric values are supported as well:

```ts
const attributes: Attributes = {
  active: {
    type: "boolean",
    true: 1,
    false: 0
  }
}
```

Thus `Attribute.true` and `Attribute.false` can be either `string` or `number`.

## Default Values

An attribute can define a default value:

```ts
const attributes: Attributes = {
  status: {
    type: "string",
    default: "active"
  }
}
```

When a value is not provided, the configured default can be used when constructing the insert statement.

## Version

An attribute can be marked as a version field:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true
  },

  name: {
    type: "string"
  },

  version: {
    type: "integer",
    version: true
  }
}
```

When building a new record, the version field is initialized to `1`.

The source provides version-field identification and initialization; it does not implement a complete optimistic-locking mechanism.

## Ignored Fields

Use `ignored` to exclude a property from persistence:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true
  },

  name: {
    type: "string"
  },

  temporaryValue: {
    ignored: true
  }
}
```

## Insert and Update Controls

### `noinsert`

Prevent an attribute from being included in an insert:

```ts
const attributes: Attributes = {
  id: {
    type: "integer",
    key: true,
    noinsert: true
  }
}
```

### `noupdate`

Prevent an attribute from being included in duplicate-key updates:

```ts
const attributes: Attributes = {
  createdAt: {
    type: "datetime",
    noupdate: true
  }
}
```

## `MySQLWriter`

`MySQLWriter<T>` writes one object.

```ts
import { MySQLWriter } from "mysql2-core"

const writer = new MySQLWriter(pool, "users", attributes)

const count = await writer.write({
  id: 1,
  name: "John",
  active: true
})
```

The operation is:

```text
write()
  │
  ├── map()
  │
  ▼
buildToSave()
  │
  ▼
execute()
```

### Mapping

A mapping function can transform the object before the SQL statement is created:

```ts
const writer = new MySQLWriter(
  pool,
  "users",
  attributes,
  false,
  (user) => ({
    ...user,
    name: user.name.trim()
  })
)
```

### `oneIfSuccess`

When `oneIfSuccess` is enabled, the result is normalized to `0` or `1`:

```ts
const writer = new MySQLWriter(
  pool,
  "users",
  attributes,
  true
)
```

The result becomes:

```text
0 → zero affected rows
1 → one or more affected rows
```

## `BatchWriter`

`BatchWriter<T>` writes an array of objects.

```ts
import { BatchWriter } from "mysql2-core"

const writer = new BatchWriter(pool, "users", attributes)

const count = await writer.write([
  { id: 1, name: "John", active: true },
  { id: 2, name: "Jane", active: true }
])
```

The objects are converted into multiple statements using `buildToSaveBatch()` and executed by the batch execution layer.

## `BufferedBatchWriter`

`BufferedBatchWriter<T>` buffers objects and executes them when the configured buffer size is reached.

```ts
import { BufferedBatchWriter } from "mysql2-core"

const writer = new BufferedBatchWriter(pool, "users", attributes, 1000)

for (const user of users) {
  await writer.write(user)
}

await writer.flush()
```

The default size is `1000`.

The execution flow is:

```text
write()
   │
   ▼
buffer
   │
   ├── buffer < size ──► wait
   │
   └── buffer >= size
             │
             ▼
           flush()
             │
             ▼
      buildToSaveBatch()
             │
             ▼
        executeBatch()
```

The final buffered records must be flushed explicitly:

```ts
await writer.flush()
```

## Execution

### `execute`

Execute one SQL statement and return its affected-row count:

```ts
import { execute } from "mysql2-core"

const count = await execute(
  pool,
  "update users set name=? where id=?",
  ["John", 1]
)
```

`execute()` accepts either a `Pool` or `PoolConnection`.

## Batch Execution

### `executeBatch`

`executeBatch()` obtains a connection, runs the batch in a transaction, and releases the connection afterward.

```ts
import { executeBatch } from "mysql2-core"

const count = await executeBatch(
  pool,
  statements
)
```

Its lifecycle is:

```text
getConnection()
      │
      ▼
beginTransaction()
      │
      ▼
execute statements
      │
      ├── success ──► commit()
      │
      └── error ────► rollback()
      │
      ▼
connection.release()
```

The connection is released even when execution fails.

### `executeBatchConnectionTx`

Use `executeBatchConnectionTx()` when the caller already owns a `PoolConnection` but wants the function to manage the transaction.

```ts
await executeBatchConnectionTx(
  connection,
  statements
)
```

### `executeBatchConnection`

Use `executeBatchConnection()` when the caller owns both the connection and transaction lifecycle.

```ts
await executeBatchConnection(
  connection,
  statements
)
```

This allows the statements to participate in an existing transaction.

## Multiple Statements
enables batch optimization by combining multiple SQL statements into a single MySQL request. This reduces the number of application-to-database round trips for batch operations. When disabled, statements are executed individually within the same transaction.

`multipleStatements` is specifically a round-trip optimization.

It enables batch optimization by combining multiple SQL statements into a single MySQL request. This reduces the number of application-to-database round trips for batch operations. When disabled, statements are executed individually within the same transaction.
```text
multipleStatements = false

Application
   │
   ├── SQL 1 ──► MySQL
   ├── SQL 2 ──► MySQL
   ├── SQL 3 ──► MySQL
   │
   └── SQL 100 ─► MySQL

≈ 100 database round trips
```

versus:

```text
multipleStatements = true

Application
   │
   └── SQL 1; SQL 2; ...; SQL 100 ──► MySQL

≈ 1 database round trip
```

For a batch containing many relatively small statements, that can be a meaningful performance improvement.


Anyway, `multipleStatements` depends on the configuration in ConnectionString. So, I use `multipleStatements` as a global configuration.

Enable:

```ts
import { resource } from "mysql2-core"

resource.multipleStatements = true
```

It gives you a simple deployment-level decision:

```text
Connection configuration
        │
        ▼
resource.multipleStatements
        │
        ├── false → individual execution
        │
        └── true  → combined batch execution
```
## Serialization

`toArray()` prepares parameter values before they are passed to `mysql2`.

`undefined` and `null` are normalized to `null`.

`Date` values remain `Date` objects.

Objects and arrays can optionally be serialized to JSON strings:

```ts
resource.string = true
```

When enabled:

```ts
const value = {
  name: "John",
  age: 30
}
```

is converted using:

```ts
JSON.stringify(value)
```

## Error Handling

MySQL duplicate-key errors are normalized by adding:

```ts
error = "duplicate"
```

to an error when it has:

```text
errno = 1062
code = ER_DUP_ENTRY
```

Example:

```ts
try {
  await writer.write(user)
} catch (err: any) {
  if (err.error === "duplicate") {
    // duplicate key
  }
}
```

The original error is otherwise propagated.

## API

### Types

```ts
StringMap
Statement
DataType
Attribute
Attributes
Metadata
```

### SQL Builders

```ts
param()
params()
metadata()
buildToSave()
buildToSaveBatch()
toString()
version()
toArray()
```

### Execution

```ts
execute()
executeBatch()
executeBatchConnectionTx()
executeBatchConnection()
```

### Connection and Transactions

```ts
getConnection()
beginTransaction()
commit()
rollback()
```

### Writers

```ts
MySQLWriter<T>
BatchWriter<T>
BufferedBatchWriter<T>
```

## Health Check

Built-in MySQL health checker.

Designed for cloud-native deployments.

Features:

* Connection validation
* Query validation
* Response time measurement
* Configurable timeout
* Kubernetes readiness and liveness probes

Example:

```typescript
const checker = new MySQLChecker(pool.promise());
const result = await checker.check();
```

Example response

```json
{
  "status": "UP",
  "details": {
    "mysql": {
      "status": "UP"
    }
  }
}
```

## Design Philosophy

### Database Abstraction

`mysql2-core` keeps the database layer small while providing a consistent abstraction over the lower-level `mysql2` API.

The main design is based on three concepts:

```text
Executor
   │
   ├── DB
   │    └── beginTransaction()
   │
   └── Transaction
        ├── commit()
        └── rollback()
```

This allows application code to depend on `DB` and `Transaction` rather than directly depending on `Pool` and `PoolConnection`.

### SQL Builder

`mysql2-core` sits between raw `mysql2` and a full ORM.

```text
Raw mysql2
    │
    ▼
mysql2-core
    │
    ├── metadata
    ├── SQL generation
    ├── persistence writers
    ├── batch execution
    └── transaction helpers
    │
    ▼
Application
```

It provides reusable persistence mechanics without introducing entity tracking, relationships, lazy loading, or a large ORM model.

## Ecosystem
[`mysql2-core`](https://www.npmjs.com/package/mysql2-core) can work with [`sql-core`](https://www.npmjs.com/package/sql-core) and [`query-mappers`](https://www.npmjs.com/package/query-mappers). They separate responsibilities into independent layers.

* SQL generation belongs to [`sql-core`](https://www.npmjs.com/package/sql-core)
* Object mapping belongs to [`query-mappers`](https://www.npmjs.com/package/query-mappers)
* MySQL execution belongs to [`mysql2-core`](https://www.npmjs.com/package/mysql2-core)

This architecture keeps applications lightweight, modular, and easy to maintain.

```text
 Application
      │
      ▼
 Repository (sql-core)
      │
      ▼
 mysql2-core
      │
      ▼
    MySQL
```

### Responsibilities

| Package                                                        | Responsibility                                                      |
|----------------------------------------------------------------|---------------------------------------------------------------------|
| [`mysql2-core`](https://www.npmjs.com/package/mysql2-core)     | MySQL execution, repositories, writers, streaming, health checks    |
| [`sql-core`](https://www.npmjs.com/package/sql-core)           | Database-independent repositories, CRUD, SQL builders, transactions |
| [`query-mappers`](https://www.npmjs.com/package/query-mappers) | Maps database rows to TypeScript models                             |

## Requirements

* Node.js
* TypeScript
* MySQL
* [`mysql2`](https://www.npmjs.com/package/mysql2)

## Important Notes

Table names and column names are inserted into generated SQL and should therefore be treated as trusted configuration.

Values are generally represented as query parameters, while SQL identifiers are generated from metadata.

`buildToSave()` uses MySQL `INSERT ... ON DUPLICATE KEY UPDATE` semantics when key fields are available. The actual duplicate condition is determined by MySQL's unique indexes.

The `version` attribute currently initializes a version field to `1` during insertion; it does not by itself provide optimistic-locking checks.

MySQL affected-row counts should be interpreted according to MySQL semantics. In particular, an upsert that does not change an existing row can report zero affected rows.

## License

MIT

# mysql2-core

`mysql2-core` is a lightweight TypeScript database utility library for MySQL applications built on top of [`mysql2`](https://www.npmjs.com/package/mysql2).

It provides reusable abstractions for SQL execution, transactions, metadata-driven persistence, batch operations, and streaming/batch writers while keeping the underlying MySQL driver accessible.

## Features

* Promise-based MySQL execution helpers
* `Executor`, `DB`, and `Transaction` abstractions
* Transaction and connection management
* Single-statement and batch execution
* Optional MySQL multiple-statement execution
* Metadata-driven insert/upsert generation
* Configurable column mappings
* Boolean value mapping
* Default values
* Ignored, insert-only, and update-only attributes
* Version-field initialization
* Scalar and count execution interfaces
* Generic `save()` and `saveBatch()` helpers
* `MySQLWriter`
* `BatchWriter`
* `BufferedBatchWriter`
* Custom SQL parameter builders for different SQL dialect conventions
* JSON serialization support for object parameters
* Duplicate-key error normalization

## Installation

```bash
npm install mysql2-core mysql2
```

## Basic Usage

The library works with a `mysql2` pool or connection.

```ts
import mysql from "mysql2"
import { execute, getConnection } from "mysql2-core"

const pool = mysql.createPool({
  host: "localhost",
  user: "root",
  password: "password",
  database: "app",
}).promise()

const affectedRows = await execute(
  pool as any,
  "update users set name = ? where id = ?",
  ["John", 1],
)

console.log(affected)
```

For applications using the callback-oriented `mysql2` pool/connection types directly, the execution helpers operate on `Pool` and `PoolConnection`.

## Generating Save Statements

`buildToSave()` converts an object and its metadata into a SQL statement.

```ts
const attributes = {
  id: {
    key: true,
    type: "integer",
  },
  name: {
    type: "string",
  },
  active: {
    type: "boolean",
  },
}

const statement = buildToSave(
  {
    id: 10,
    name: "John",
    active: true,
  },
  "users",
  attributes,
)
```

When a key is available, the generated statement uses MySQL's duplicate-key upsert syntax:

```sql
insert into users(...)
values(...)
on duplicate key update ...
```

When the key is missing, the operation becomes a normal insert.

## Saving Objects

The `save()` helper combines statement generation and execution:

```ts
const affectedRows = await save(
  pool,
  {
    id: 10,
    name: "John",
    active: true,
  },
  "users",
  attributes,
)
```

The same helper can also receive a custom execution function:

```ts
const affectedRows = await save(
  async (sql, args) => {
    return executor.execute(sql, args)
  },
  user,
  "users",
  attributes,
)
```

This makes the SQL-building component usable with a custom database abstraction.

## Batch Saving

Multiple objects can be converted into statements with:

```ts
const statements = buildToSaveBatch(
  users,
  "users",
  attributes,
)
```

Or directly executed:

```ts
const affected = await saveBatch(
  pool,
  users,
  "users",
  attributes,
)
```

Multiple statements are executed inside a transaction.

## Batch Execution

Use `executeBatch()` for a collection of SQL statements:

```ts
const count = await executeBatch(pool, [
  {
    query: "update users set active = ? where id = ?",
    params: [true, 1],
  },
  {
    query: "update users set active = ? where id = ?",
    params: [false, 2],
  },
])
```

For multiple statements, the helper obtains a connection, starts a transaction, executes the statements, and commits the transaction.

If an execution fails, the transaction is rolled back and the original error is re-thrown.

## Multiple Statements

The library can optionally combine statements into one MySQL request.

```ts
resource.multipleStatements = true
```

When enabled, statements are concatenated with semicolons and executed together.

When disabled, statements are executed individually inside the same transaction.

For safety, table names and column names should always come from trusted application configuration and should never be derived directly from untrusted input.

## Transactions

Connection and transaction helpers are available directly:

```ts
const connection = await getConnection(pool)

await beginTransaction(connection)

try {
  await execute(connection, "update ...", [...])
  await execute(connection, "insert ...", [...])

  await commit(connection)
} catch (err) {
  await rollback(connection)
  throw err
}
```

The batch execution APIs already provide this transaction handling automatically.

## Boolean Mapping

Boolean attributes can specify the values stored in MySQL:

```ts
const attributes = {
  active: {
    type: "boolean",
    true: 1,
    false: 0,
  },
}
```

The generated parameters become:

```text
true  -> 1
false -> 0
```

Custom values are supported:

```ts
const attributes = {
  active: {
    type: "boolean",
    true: "Y",
    false: "N",
  },
}
```

## Object Parameters

`toArray()` normalizes query parameters.

By default, JavaScript objects are passed to the MySQL driver as objects.

The library can optionally serialize object values to JSON:

```ts
resource.string = true
```

Dates are preserved as `Date` objects.

## Duplicate Errors

MySQL duplicate-key errors are normalized by `buildError()`.

For:

```text
ER_DUP_ENTRY
errno = 1062
```

the error receives:

```ts
error = "duplicate"
```

This allows application code to recognize duplicate persistence failures without depending entirely on MySQL's error-code representation.

## Writers

### MySQLWriter

`MySQLWriter<T>` provides a reusable object writer.

```ts
const writer = new MySQLWriter(
  pool,
  "users",
  attributes,
)

await writer.write({
  id: 1,
  name: "John",
  active: true,
})
```

An optional mapper can transform the object before persistence:

```ts
const writer = new MySQLWriter(
  pool,
  "users",
  attributes,
  false,
  user => ({
    ...user,
    name: user.name.trim(),
  }),
)
```

The `oneIfSuccess` option converts a positive affected-row count into `1`:

```ts
const writer = new MySQLWriter(
  pool,
  "users",
  attributes,
  true,
)
```

## BatchWriter

`BatchWriter<T>` accepts a collection of objects and writes them as one transactional batch.

```ts
const writer = new BatchWriter(
  pool,
  "users",
  attributes,
)

await writer.write(users)
```

A mapper can also be supplied:

```ts
const writer = new BatchWriter(
  pool,
  "users",
  attributes,
  user => ({
    ...user,
    name: user.name.trim(),
  }),
)
```

## BufferedBatchWriter

`BufferedBatchWriter<T>` accumulates objects until a configurable batch size is reached.

```ts
const writer = new BufferedBatchWriter(
  pool,
  "users",
  attributes,
  1000,
)

for (const user of users) {
  await writer.write(user)
}

await writer.flush()
```

This is useful when processing large collections without building one large SQL request.

The final `flush()` should be called after the input stream has ended so that the remaining objects are persisted.

## Number Conversion

`toString()` converts valid JavaScript numbers into SQL-safe numeric literals:

```ts
toString(123)
// "123"

toString(NaN)
// "null"

toString(Infinity)
// "null"
```

Non-finite numbers are represented as SQL `null`.

## Design

`mysql2-core` intentionally keeps the persistence model small.

The library does not attempt to become a full ORM. Instead, it provides a thin layer around:

```text
mysql2
   │
   ├── connection / pool
   ├── query execution
   └── transactions
          │
          ▼
     mysql2-core
          │
          ├── Executor
          ├── Metadata
          ├── SQL builders
          ├── save helpers
          └── writers
```

The application remains responsible for defining its entities, metadata, business rules, and queries.

## Important Notes

Table names and column names are inserted into generated SQL and should therefore be treated as trusted configuration.

Values are generally represented as query parameters, while SQL identifiers are generated from metadata.

`buildToSave()` uses MySQL `INSERT ... ON DUPLICATE KEY UPDATE` semantics when key fields are available. The actual duplicate condition is determined by MySQL's unique indexes.

The `version` attribute currently initializes a version field to `1` during insertion; it does not by itself provide optimistic-locking checks.

MySQL affected-row counts should be interpreted according to MySQL semantics. In particular, an upsert that does not change an existing row can report zero affected rows.

## License

MIT


# mysql2-core

Lightweight TypeScript utilities for building and executing MySQL statements with [`mysql2`](https://www.npmjs.com/package/mysql2).

`mysql2-core` provides a metadata-driven persistence layer with support for single records, batch operations, buffered streaming writes, transactions, and configurable value mapping.


# mysql2-core

A lightweight MySQL database adapter built on top of **mysql2** for the **SQL Repository** framework.

This library provides connection management, transaction handling, query execution, object mapping, batch operations, streaming, exporting, and health checking while remaining completely independent from SQL generation.

Unlike traditional ORMs, this library **does not build SQL**. Instead, it executes SQL generated by the SQL Repository library (or any SQL source) and provides a clean, type-safe runtime layer.

### Example
- [sql-modular-sample](https://github.com/source-code-template/sql-modular-sample): RESI API with express and MySQL

---

# Philosophy

This library has one responsibility:

> **Execute SQL efficiently.**

It intentionally separates SQL execution from SQL generation.

```
                Application
                     │
                     ▼
            SQL Repository Library
              (SQL Generation)
                     │
                     ▼
              Executor Interface
                     │
                     ▼
                MySQL Adapter
                     │
                     ▼
                   mysql2
                     │
                     ▼
                   MySQL
```

This separation makes the entire stack easier to maintain, test, and extend.

---

# Features

- Built on top of **mysql2**
- Connection Pool Management
- Transaction Management
- Query Execution
- Command Execution
- Batch Execution
- Streaming Query Results
- Bulk Data Import
- CSV/Data Export
- Object Mapping
- Boolean Conversion
- Database Health Check
- Promise-based API
- Repository Friendly
- Zero ORM Dependencies

---

# Why Another MySQL Library?

Most MySQL libraries are either:

- Low-level drivers (`mysql2`)
- Full-featured ORMs (TypeORM, Prisma, Sequelize)

This library focuses on infrastructure.

It provides:

- Connection management
- Transactions
- Repository integration
- Batch execution
- Streaming

without hiding SQL from developers.

---

# Architecture

```
                  Application
                       │
                       ▼
              SQL Repository Layer
                       │
                       ▼
               Executor Interface
                       │
                       ▼
                 MySQL Adapter
        ┌──────────────┼──────────────┐
        ▼              ▼              ▼
    Connection     Transaction      Stream
        │              │              │
        └──────────────┼──────────────┘
                       ▼
                    mysql2
                       │
                       ▼
                     MySQL
```

---

# Installation

```bash
npm install mysql2
```

```bash
npm install mysql2-core
```

---

# Creating a Database

```ts
import { MySQLDB } from "mysql2-core"

const db = new MySQLDB({
  host: "localhost",
  port: 3306,
  database: "demo",
  user: "root",
  password: "password"
})
```

---

# Query

```ts
const users = await db.query<User>(
  "SELECT * FROM users WHERE age > ?",
  [18]
)
```

---

# Execute

```ts
await db.execute(
  "UPDATE users SET active = ? WHERE id = ?"
  [true, 10]
)
```

---

# Transactions

```ts
const tx = await db.beginTransaction()
try {
  await tx.execute(
    "INSERT INTO users(name) VALUES(?)",
    ["John"]
  )
  await tx.commit()
}
catch (err) {
  await tx.rollback()
}
```

---

# Batch Execution

```ts
await db.executeBatch([
  {
    query: "INSERT INTO users(name) VALUES(?)",
    params: ["John"]
  },
  {
    query: "INSERT INTO users(name) VALUES(?)",
    params: ["Jane"]
  }
])
```

---

# Streaming

Stream large result sets without loading everything into memory.

```ts
await db.stream(
  "SELECT * FROM users",
    [],
    async user => {
        console.log(user)
    }
)
```

Ideal for:

- ETL
- Migration
- Reporting
- Exporting millions of rows

---

# Bulk Writer

Insert data efficiently.

```ts
const writer = new MySQLWriter(db)
await writer.write(users)
```

---

# Batch Writer

```ts
const writer = new BatchWriter(db)
await writer.write(users)
```

---

# Stream Writer

```ts
const writer = new BufferedBatchWriter(db)
await writer.write(stream)
```

Useful for importing very large datasets.

---

# Export

Export query results without loading everything into memory.

```ts
await exporter.export(
  "SELECT * FROM users",
  "users.csv"
)
```

---

# Object Mapping

Rows are automatically mapped into TypeScript objects.

```ts
interface User {
  id: number
  name: string
  active: boolean
}
```

```ts
const users = await db.query<User>(
  sql
)
```

---

# Boolean Conversion

Automatically converts database values.

```
0  -> false
1  -> true
NULL -> null
```

---

# Health Check

```ts
const ok = await checker.check()
```

Perfect for

- Kubernetes
- Docker
- Load Balancers
- Monitoring

---

# Repository Integration

Designed to work seamlessly with **SQL Repository**.

```
 Application
      │
      ▼
SqlRepository
      │
      ▼
  Executor
      │
      ▼
MySQL Adapter
      │
      ▼
   mysql2
```

The repository layer never depends directly on mysql2.

---

# Connection Pool

Internally the adapter manages a connection pool.

```
 Application
      │
      ▼
Pool Manager
      │
      ▼
 mysql2 Pool
```

Connection reuse improves performance.

---

# Transaction Model

```
 Application
      │
      ▼
 Transaction
      │
      ▼
PoolConnection
      │
      ▼
   mysql2
```

Transactions are isolated from application code.

---

# Error Handling

Database errors are propagated as Promise rejections.

```ts
try {
  await db.execute(sql)
}
catch(err){
  console.error(err)
}
```

---

# Performance

The adapter is designed for high throughput.

Features include:

- Connection Pooling
- Prepared Statement Parameters
- Batch Execution
- Streaming Queries
- Minimal Object Allocation
- Thin Wrapper over mysql2

---

# Design Goals

- Lightweight
- Predictable
- SQL-first
- Repository Friendly
- Driver Independent
- Easy to Debug
- Easy to Extend
- High Performance
- Low Memory Usage

---

# Comparison

| Feature | mysql2-core | mysql2 | TypeORM |
|----------|---------------|---------|----------|
| Connection Pool | ✅ | ✅ | ✅ |
| Transactions | ✅ | ✅ | ✅ |
| Streaming | ✅ | ✅ | Partial |
| Repository Support | ✅ | ❌ | ✅ |
| Batch Execution | ✅ | Manual | Partial |
| SQL Generation | ❌ | ❌ | ORM |
| ORM | ❌ | ❌ | ✅ |
| Lightweight | ✅ | ✅ | ❌ |

---

# Project Structure

```
MySQLDB
│
├── Connection Pool
├── Transactions
├── Query Execution
├── Execute
├── Batch Execute
├── Stream
├── Exporter
├── Object Mapper
├── Health Checker
└── Utilities
```

---

# Future Roadmap

Future versions will introduce:

- SQL AST Compiler integration
- PostgreSQL Adapter
- SQL Server Adapter
- Oracle Adapter
- SQLite Adapter
- Dialect Abstraction
- Prepared Statement Cache
- Retry Policies
- Metrics & Tracing
- Connection Observability

---

# Relationship with SQL Repository

This library is intended to be used together with the SQL Repository library.

```
                 SQL Repository
           (Metadata + SQL Builder)
                      │
                      ▼
               Executor Interface
                      │
        ┌─────────────┴─────────────┐
        │                           │
        ▼                           ▼
   MySQL Adapter             PostgreSQL Adapter
        │                           │
        ▼                           ▼
     mysql2                        pg
```

The SQL Repository library generates SQL.

This library executes SQL.

Together they provide a lightweight, SQL-first data access framework.

---

# Contributing

Contributions are welcome!

Feel free to submit issues, feature requests, or pull requests to improve the project.

---

# License

MIT License
