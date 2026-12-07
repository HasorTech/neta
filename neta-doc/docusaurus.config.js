// Licensed under the Apache License, Version 2.0. See LICENSE.txt.
const {themes} = require('prism-react-renderer');
const ecosystem = require('./hasor-tech/config');
const {onlineOrigins} = require('./hasor-tech/routes');
const {replaceVariables} = require('./plugins/projectVars');

module.exports = ecosystem({
    title: 'Neta',
    tagline: 'Java 异步网络开发框架',
    url: process.env.DOCS_URL || onlineOrigins.neta,
    baseUrl: process.env.DOCS_BASE_URL || '/',
    trailingSlash: true,
    favicon: 'img/favicon/neta.svg',
    organizationName: 'HasorTech',
    projectName: 'neta',
    onBrokenLinks: 'throw',
    onBrokenAnchors: 'throw',
    markdown: {
        preprocessor: ({fileContent}) => replaceVariables(fileContent),
        parseFrontMatter: ({filePath, fileContent, defaultParseFrontMatter}) => defaultParseFrontMatter({
            filePath,
            fileContent: replaceVariables(fileContent),
        }),
        hooks: {onBrokenMarkdownLinks: 'throw', onBrokenMarkdownImages: 'throw'},
    },
    i18n: {defaultLocale: 'zh-cn', locales: ['zh-cn', 'en']},
    presets: [['classic', {
        blog: false,
        docs: {
            path: 'docs/cn/docusaurus-plugin-content-docs/current',
            sidebarPath: require.resolve('./sidebars.js'),
            // The inherited release pages belong to dbVisitor. Keep them out of the Neta site.
            exclude: ['**/_*.{js,jsx,ts,tsx,md,mdx}', '**/_*/**', '**/*.test.*', '**/__tests__/**', 'releases/{archive,5.2.x,5.3.x,5.4.x}/**'],
        },
        theme: {customCss: require.resolve('./src/css/custom.css')},
    }]],
    themes: [[require.resolve('@easyops-cn/docusaurus-search-local'), {
        hashed: true,
        language: ['en', 'zh'],
        indexBlog: false,
        indexPages: true,
    }]],
    themeConfig: {
        colorMode: {defaultMode: 'light', disableSwitch: true, respectPrefersColorScheme: false},
        prism: {theme: themes.github, additionalLanguages: ['java', 'bash', 'diff', 'json']},
        footer: {copyright: `Copyright © ${new Date().getFullYear()} Neta. Built with Docusaurus.`},
    },
}, 'neta');
