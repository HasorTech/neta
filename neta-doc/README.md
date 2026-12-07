
## build website
npm run build

https://github.com/jean-humann/docs-to-pdf

## release versions and prepare next SNAPSHOT version
    mvn release:clean release:prepare -Dmaven.test.skip -Prelease

## push to center maven repository (version tag must be RELEASE)
    mvn clean package install deploy -Prelease



数据的传播
异常的传播

## 本地预览

安装 npm 依赖后运行 `npm run start:alone`，访问 `http://localhost:5305/`。英文开发预览使用 `npm run start:alone -- --locale en`。运行 `npm run build` 构建中英文站点。
