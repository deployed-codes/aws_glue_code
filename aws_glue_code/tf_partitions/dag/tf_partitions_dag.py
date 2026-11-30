import os
from dagfactory import load_yaml_dags

config_path = os.path.join(os.path.dirname(__file__), "tf_partitions_dag.yaml")
load_yaml_dags(globals_dict=globals(), config_filepath=config_path)
