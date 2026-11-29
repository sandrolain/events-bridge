---
url: https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/README.md
title: mongo-go-driver/README.md at v2.10.1 · mongodb/mongo-go-driver · GitHub
saved_at: "2026-11-28T12:43:03Z"
description: The Official Golang driver for MongoDB. Contribute to mongodb/mongo-go-driver development by creating an account on GitHub.
---

[![](https://github.com/mongodb/mongo-go-driver/raw/v2.10.1/etc/assets/mongo-gopher.png)](https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/etc/assets/mongo-gopher.png)

[![docs](https://github.com/mongodb/mongo-go-driver/raw/v2.10.1/etc/assets/godev-mongo-blue.svg)](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2/mongo)[![docs](https://github.com/mongodb/mongo-go-driver/raw/v2.10.1/etc/assets/godev-bson-blue.svg)](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2/bson)[![](https://github.com/mongodb/mongo-go-driver/raw/v2.10.1/etc/assets/docs-mongodb-green.svg)](https://www.mongodb.com/docs/drivers/go/current/)[![OpenSSF Scorecard](https://camo.githubusercontent.com/aef2aff5587d184b88922dfc159b2556b750e7d55c63244a32f6729d5cfad2f3/68747470733a2f2f6170692e736563757269747973636f726563617264732e6465762f70726f6a656374732f6769746875622e636f6d2f6d6f6e676f64622f6d6f6e676f2d676f2d6472697665722f6261646765)](https://securityscorecards.dev/viewer/?uri=github.com/mongodb/mongo-go-driver)

The MongoDB supported driver for Go.

See the following resources to learn more about upgrading from version 1.x to 2.0.:

- [v2.0 Migration Guide](https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/docs/migration-2.0.md)
- [v2.0 What's New](https://www.mongodb.com/docs/drivers/go/upcoming/whats-new/#what-s-new-in-2.0)

The MongoDB Go Driver follows [semantic versioning](https://semver.org/) for its releases.

- Go 1.25 or higher. The Go Driver supports the last two Go minor versions.
- Go 1.26 or higher is required to run the driver test suite.
- MongoDB 4.4 and higher.

The recommended way to get started using the MongoDB Go Driver is by using Go modules to install the dependency in
your project. This can be done either by importing packages from `go.mongodb.org/mongo-driver` and having the build
step install the dependency or by explicitly running

```
go get go.mongodb.org/mongo-driver/v2/mongo
```

To get started with the driver, import the `mongo` package and create a `mongo.Client` with the `Connect` function:

```
import (
    "context"
    "time"

    "go.mongodb.org/mongo-driver/v2/mongo"
    "go.mongodb.org/mongo-driver/v2/mongo/options"
    "go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

client, _ := mongo.Connect(options.Client().ApplyURI("mongodb://localhost:27017"))
```

Make sure to defer a call to `Disconnect` after instantiating your client:

```
defer func() {
    if err := client.Disconnect(ctx); err != nil {
        panic(err)
    }
}()
```

For more advanced configuration and authentication, see the [documentation for mongo.Connect](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2/mongo#Connect).

Calling `Connect` does not block for server discovery. If you wish to know if a MongoDB server has been found and connected to,
use the `Ping` method:

```
ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
defer cancel()

_ = client.Ping(ctx, readpref.Primary())
```

To insert a document into a collection, first retrieve a `Database` and then `Collection` instance from the `Client`:

```
collection := client.Database("testing").Collection("numbers")
```

The `Collection` instance can then be used to insert documents:

```
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

res, _ := collection.InsertOne(ctx, bson.D{{"name", "pi"}, {"value", 3.14159}})
id := res.InsertedID
```

To use `bson.D`, you will need to add `"go.mongodb.org/mongo-driver/v2/bson"` to your imports.

Your import statement should now look like this:

```
import (
    "context"
    "log"
    "time"

    "go.mongodb.org/mongo-driver/v2/bson"
    "go.mongodb.org/mongo-driver/v2/mongo"
    "go.mongodb.org/mongo-driver/v2/mongo/options"
    "go.mongodb.org/mongo-driver/v2/mongo/readpref"
)
```

Several query methods return a cursor, which can be used like this:

```
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

cur, err := collection.Find(ctx, bson.D{})
if err != nil {
  log.Fatal(err)
}

defer cur.Close(ctx)
for cur.Next(ctx) {
    var result bson.D
    if err := cur.Decode(&result); err != nil {
      log.Fatal(err)
    }

    // do something with result....
}

if err := cur.Err(); err != nil {
    log.Fatal(err)
}
```

For methods that return a single item, a `SingleResult` instance is returned:

```
var result struct {
    Value float64
}

filter := bson.D{{"name", "pi"}}
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()

err := collection.FindOne(ctx, filter).Decode(&result)
if errors.Is(err, mongo.ErrNoDocuments) {
    // Do something when no record was found
} else if err != nil {
    log.Fatal(err)
}

// Do something with result...
```

Additional examples and documentation can be found under the examples directory and [on the MongoDB Documentation website](https://www.mongodb.com/docs/drivers/go/current/).

Network compression will reduce bandwidth requirements between MongoDB and the application.

The Go Driver supports the following compression algorithms:

1. [Snappy](https://google.github.io/snappy/) ( `snappy`): available in MongoDB 3.4 and later.
2. [Zlib](https://zlib.net/) ( `zlib`): available in MongoDB 3.6 and later.
3. [Zstandard](https://github.com/facebook/zstd/) ( `zstd`): available in MongoDB 4.2 and later.

Compression can be enabled using the `compressors` parameter on the connection string or by using [`ClientOptions.SetCompressors`](https://pkg.go.dev/go.mongodb.org/mongo-driver/mongo/options#ClientOptions.SetCompressors):

```
opts := options.Client().ApplyURI("mongodb://localhost:27017/?compressors=snappy,zlib,zstd")
client, _ := mongo.Connect(opts)
```

```
opts := options.Client().SetCompressors([]string{"snappy", "zlib", "zstd"})
client, _ := mongo.Connect(opts)
```

If compressors are set, the Go Driver negotiates with the server to select the first common compressor. For server configuration and defaults, refer to [`networkMessageCompressors`](https://www.mongodb.com/docs/manual/reference/program/mongod/#std-option-mongod.--networkMessageCompressors).

Messages compress when both parties enable network compression; otherwise, messages remain uncompressed

For issues with, questions about, or feedback for the Go Driver, please look into our [support channels](https://www.mongodb.com/docs/manual/support/), including [StackOverflow](https://stackoverflow.com/questions/tagged/mongodb%20go?sort=Newest).

New features and bugs can be reported on the [GODRIVER Jira project](https://jira.mongodb.org/browse/GODRIVER).

Check out the [GODRIVER Jira project](https://jira.mongodb.org/browse/GODRIVER) for tickets that need completing. See our [contribution guidelines](https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/docs/CONTRIBUTING.md) for details.

Commits to master are run automatically on [evergreen](https://evergreen.mongodb.com/waterfall/mongo-go-driver).

See our [common issues](https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/docs/common-issues.md) documentation for troubleshooting frequently encountered issues.

- The Go Gopher artwork by [@ashleymcnamara](https://github.com/ashleymcnamara)
- The original Go Gopher was designed by [Renee French](http://reneefrench.blogspot.com/)

The MongoDB Go Driver is licensed under the [Apache License](https://github.com/mongodb/mongo-go-driver/blob/v2.10.1/LICENSE).