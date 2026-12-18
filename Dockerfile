FROM datajoint/jupyter:python3.6

RUN pip uninstall -y datajoint
RUN pip install datajoint

ADD . /src/U19-pipeline
# u19-alignment is a workspace package, not on PyPI: install it first.
RUN pip install -e /src/U19-pipeline/packages/u19-alignment -e /src/U19-pipeline

