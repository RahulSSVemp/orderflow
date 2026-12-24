# One image recipe for all services. The jar is built on the host first: mvn package
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY target/*-service.jar app.jar
USER nobody
ENTRYPOINT ["java", "-Xmx256m", "-jar", "app.jar"]
