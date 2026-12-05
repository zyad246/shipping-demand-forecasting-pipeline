#!/usr/bin/env python3
"""
Script to run Spark test from within Docker container
This should be executed inside the spark-master container
"""

import subprocess
import sys
import os

def run_spark_test():
    """Run the Spark test script"""
    try:
        # Change to the apps directory where test_spark.py is located
        os.chdir('/opt/spark-apps')
        
        # Run the test script using spark-submit
        cmd = [
            'spark-submit',
            '--master', 'spark://spark-master:7077',
            '--deploy-mode', 'client',
            '--driver-memory', '2g',
            '--executor-memory', '2g',
            '--executor-cores', '2',
            '--conf', 'spark.driver.host=spark-master',
            '--conf', 'spark.driver.bindAddress=0.0.0.0',
            '--conf', 'spark.sql.adaptive.enabled=true',
            '--conf', 'spark.sql.adaptive.coalescePartitions.enabled=true',
            'test_spark.py'
        ]
        
        print("Running Spark test with command:")
        print(" ".join(cmd))
        print("-" * 50)
        
        result = subprocess.run(cmd, capture_output=True, text=True)
        
        print("STDOUT:")
        print(result.stdout)
        
        if result.stderr:
            print("STDERR:")
            print(result.stderr)
        
        print(f"Exit code: {result.returncode}")
        
        if result.returncode == 0:
            print("✅ Spark test completed successfully!")
        else:
            print("❌ Spark test failed!")
            
    except Exception as e:
        print(f"Error running Spark test: {e}")
        sys.exit(1)

if __name__ == "__main__":
    run_spark_test() 
