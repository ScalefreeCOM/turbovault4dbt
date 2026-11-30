import os
from backend.turbovault import TurboVault
class Events:
    def __init__(self, **kwargs) -> None:

        self.print2FeedbackConsole : function = kwargs.get('print2FeedbackConsole')
        self.TurboVault : object = TurboVault(
            turboVaultconfigs= kwargs.get('config'), 
            print2FeedbackConsole= self.print2FeedbackConsole,
            validSourcePlatforms= kwargs.get('validSourcePlatforms'),
            )

    
    def onDropdownSelection(self, selection: str) -> list:
        if selection == 'Excel':
            self.TurboVault.excel.read()
            newSources : list = self.TurboVault.excel.data_structure['source_list']
        elif selection == 'Google Sheets':
            self.TurboVault.googleSheets.read()
            newSources : list = self.TurboVault.googleSheets.data_structure['source_list']
        elif selection == 'Snowflake':
            self.TurboVault.snowflake.read()
            newSources : list = self.TurboVault.snowflake.data_structure['source_list']         
        elif selection == 'BigQuery':
            self.TurboVault.bigquery.read()
            newSources : list = self.TurboVault.bigquery.data_structure['source_list']
        elif selection == 'Database':
            self.TurboVault.Database.read()
            newSources : list = self.TurboVault.Database.data_structure['source_list']
        return newSources
    
    def onPressStart(self, selections) -> None:    
        if selections['SourcePlatform'] == 'Excel':
            self.TurboVault.excel.setTODO(
                SourceYML = selections['SourceYML'], 
                Tasks = selections['Tasks'] , 
                Sources= selections['Sources'], 
                DBDocs= selections['DBDocs'], 
                Properties= selections['Properties'],
                ) 
            self.TurboVault.doRunForExcel()
            self.TurboVault.excel.read()
        elif selections['SourcePlatform'] == 'Google Sheets':
            self.TurboVault.googleSheets.setTODO(
                SourceYML = selections['SourceYML'], 
                Tasks = selections['Tasks'] , 
                Sources= selections['Sources'], 
                DBDocs= selections['DBDocs'], 
                Properties= selections['Properties'],
                ) 
            self.TurboVault.doRunForGoogleSheets()

        elif selections['SourcePlatform'] == 'Snowflake':
            self.TurboVault.snowflake.setTODO(
                SourceYML = selections['SourceYML'], 
                Tasks = selections['Tasks'] , 
                Sources= selections['Sources'], 
                DBDocs= selections['DBDocs'], 
                Properties= selections['Properties'],
                ) 
            self.TurboVault.doRunForSnowflake()
        
        elif selections['SourcePlatform'] == 'BigQuery':
            self.TurboVault.bigquery.setTODO(
                SourceYML = selections['SourceYML'], 
                Tasks = selections['Tasks'] , 
                Sources= selections['Sources'], 
                DBDocs= selections['DBDocs'], 
                Properties= selections['Properties'],
                ) 
            self.TurboVault.doRunForBigQuery()
            
        elif selections['SourcePlatform'] == 'Database':
            self.TurboVault.Database.setTODO(
                SourceYML = selections['SourceYML'], 
                Tasks = selections['Tasks'] , 
                Sources= selections['Sources'], 
                DBDocs= selections['DBDocs'], 
                Properties= selections['Properties'],
                ) 
            self.TurboVault.doRunForDatabase()

    def getOutputDir(self, selection: str) -> str:
        attr = {
            'Excel': 'excel',
            'Google Sheets': 'googleSheets',
            'Snowflake': 'snowflake',
            'BigQuery': 'bigquery',
            'Database': 'Database',
        }.get(selection)
        source = getattr(self.TurboVault, attr, None) if attr else None
        model_path = source.data_structure.get('model_path') if source else None
        if not model_path:
            return os.path.abspath('./models/')
        # Placeholders like @@GroupName resolve per entity, so open their common parent.
        return os.path.abspath(model_path.split('@@')[0])
