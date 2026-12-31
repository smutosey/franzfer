ARG BASE=franzfer:sidecar-qa
FROM ${BASE}
USER root
RUN apt-get -o Acquire::Retries=1 update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends valgrind
USER 10001:10001
ENTRYPOINT ["/usr/bin/valgrind","--tool=memcheck","--trace-children=yes","--leak-check=full","--show-leak-kinds=definite,indirect,possible","--errors-for-leak-kinds=definite,indirect","--error-exitcode=53","/usr/bin/franzfer"]
