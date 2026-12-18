# Copy-paste parameter values — special_projects

Team folder is `special_projects` (not marketing_data_products).

## Copy_Data -> Source tab -> Dataset properties

container:
```
@pipeline().parameters.p_source_container
```

fileName:
```
@pipeline().parameters.p_data_file_pattern
```

folderPath:
```
@pipeline().parameters.p_source_folder
```

## Copy_Data -> Sink tab -> Dataset properties

container:
```
@pipeline().parameters.p_landing_container
```

folderPath (or folder_path, whichever name your sink dataset uses):
```
@concat(pipeline().parameters.p_team_folder, '/incoming/', pipeline().parameters.p_source_name, '/batch_', variables('v_batch_id'))
```

## Copy_Success -> Source tab -> Dataset properties

container:
```
@pipeline().parameters.p_source_container
```

folderPath:
```
special_projects/_templates
```

fileName:
```
_SUCCESS
```

## Copy_Success -> Sink tab -> Dataset properties

container:
```
@pipeline().parameters.p_landing_container
```

folder_path:
```
@concat(pipeline().parameters.p_team_folder, '/incoming/', pipeline().parameters.p_source_name, '/batch_', variables('v_batch_id'))
```

## Set_batch_id variable value

```
@formatDateTime(utcNow(), 'yyyyMMdd_HHmmss')
```

## Debug parameter values (example)

p_team_folder:
```
special_projects
```

p_source_name:
```
airports
```

p_data_file_pattern:
```
*.csv
```

p_source_container, p_source_folder, p_landing_container: use your real
container/folder names.

## Databricks job parameters

team_incoming_path:
```
abfss://<container>@<account>.dfs.core.windows.net/special_projects/incoming/
```

bronze_schema:
```
<catalog>.bronze
```

control_table:
```
<catalog>.bronze._ingestion_control
```

allowed_sources:
```
airports,sample_flights
```

registry_json:
```
[]
```
