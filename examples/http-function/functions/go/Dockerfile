FROM golang:1.27.5-alpine3.25 AS build
WORKDIR /src
COPY go.mod main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /server .

FROM scratch
COPY --from=build /server /server
USER 1000:1000
ENTRYPOINT ["/server"]
