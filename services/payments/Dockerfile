FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY Payments.java .
RUN javac -d /out Payments.java

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /out .
# A named volume mounted on /data takes over this owner.
RUN mkdir /data && chown nobody /data
USER nobody
EXPOSE 9003
CMD ["java", "-cp", "/app", "Payments"]
