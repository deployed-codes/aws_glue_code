from job import PartitionJob
from glue_lib.runtime import GlueRuntime
from glue_lib.bootstrap import GlueBootstrap

def main() -> None:

    with GlueBootstrap().initialize() as context:
        PartitionJob(context).execute()
        context.commit()

if __name__ == "__main__":
    main()
