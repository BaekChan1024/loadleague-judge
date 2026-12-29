# 채점기 이미지. 표준 라이브러리만 쓰므로 빌드 중에 내려받는 의존성이 없다.
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
COPY problems ./problems
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/judge ./cmd/judge

FROM alpine:3.21
ARG VERSION=dev
# 실행 스크립트가 이 값을 보고, 저장소의 커밋과 다르면 이미지를 다시 만든다.
LABEL loadleague.version=$VERSION
COPY --from=build /out/judge /usr/local/bin/judge
ENTRYPOINT ["judge"]
