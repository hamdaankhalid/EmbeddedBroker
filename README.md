# EmbeddedBroker

An embedded message broker library for .NET

## Projects

- **EmbeddedBroker** — Core library.
- **EmbeddedBrokerSample** — Sample console application demonstrating usage.

## Getting Started

```bash
dotnet build
dotnet run --project EmbeddedBrokerSample
```

## Internals

Each topic has a FasterLog under the hood. Topics support multiple readers and multiple writers.
Writers and readers can concurrently operate on the topic.