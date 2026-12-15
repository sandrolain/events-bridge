FROM debian:bookworm-slim

RUN apt-get update && apt-get install -y --no-install-recommends apache2 git ca-certificates curl && \
	 rm -rf /var/lib/apt/lists/* && \
	 a2enmod cgi env && \
	 mkdir -p /var/lib/git/repos && \
	 chown -R www-data:www-data /var/lib/git

COPY apache-git.conf /etc/apache2/sites-available/000-default.conf
COPY seed.sh /usr/local/bin/seed-repository
RUN chmod 0755 /usr/local/bin/seed-repository

ENV GIT_PROJECT_ROOT=/var/lib/git/repos
ENV GIT_HTTP_EXPORT_ALL=1
EXPOSE 8080

CMD ["apachectl", "-D", "FOREGROUND"]
