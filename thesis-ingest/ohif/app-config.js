window.config = {
  routerBasename: '/',
  showStudyList: false,
  extensions: [],
  modes: [],
  dataSources: [
    {
      namespace: '@ohif/extension-default.dataSourcesModule.dicomweb',
      sourceName: 'thesis-local',
      configuration: {
        friendlyName: 'Local thesis image previews',
        name: 'thesis-local',
        qidoRoot: 'http://localhost:8000/dicom-web',
        wadoRoot: 'http://localhost:8000/dicom-web',
        wadoUriRoot: 'http://localhost:8000/dicom-web',
        qidoSupportsIncludeField: true,
        imageRendering: 'wadors',
        thumbnailRendering: 'wadors',
        enableStudyLazyLoad: false,
        supportsFuzzyMatching: false,
        supportsWildcard: false,
        dicomUploadEnabled: false,
        bulkDataURI: {
          enabled: true,
          relativeResolution: 'studies',
        },
      },
    },
  ],
  defaultDataSourceName: 'thesis-local',
};
