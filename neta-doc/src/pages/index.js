// Licensed under the Apache License, Version 2.0. See LICENSE.txt.
import React from 'react';
import Link from '@docusaurus/Link';
import Translate, {translate} from '@docusaurus/Translate';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Layout from '@theme/Layout';
import Community from '@site/hasor-tech/Community';
import LicenseBadge from '@site/static/img/projects/icons/license.svg';
import styles from './index.module.css';

const sections = [
    {
        title: <Translate id="neta.pipeline.title">协议管线</Translate>,
        description: <Translate id="neta.pipeline.description">用单工器与双工器组织解码、编码和协议处理。</Translate>,
        path: '/docs/guides/principle/pipline/about',
    },
    {
        title: <Translate id="neta.flow.title">消息与事件</Translate>,
        description: <Translate id="neta.flow.description">沿管线传递数据、事件和异常，让连接、协议和业务各有清晰的职责。</Translate>,
        path: '/docs/guides/principle/flow/about',
    },
    {
        title: <Translate id="neta.transport.title">网络传输</Translate>,
        description: <Translate id="neta.transport.description">按场景选择 TCP、UDP 或虚拟通道，构建客户端与服务端。</Translate>,
        path: '/docs/guides/protocol/transport/tcp',
    },
];

export default function Home() {
    const mascot = useBaseUrl('/img/projects/neta.svg');
    const title = translate({id: 'neta.home.title', message: 'Java 异步网络开发框架'});
    const description = translate({
        id: 'neta.home.description',
        message: '基于 Java AIO，通过事件驱动的协议管线构建网络客户端与服务端。',
    });
    return <Layout title={title} description={description}>
        <main>
            <header className={styles.hero}>
                <div className={`container ${styles.heroLayout}`}>
                    <div>
                        <h1>{title}</h1>
                        <p className={styles.description}>{description}</p>
                        <p className={styles.status}><Translate id="neta.home.status">项目持续开发中</Translate></p>
                        <div className={styles.actions}>
                            <Link className="button button--primary" to="/docs/guides/quickstart/echo_server">
                                <Translate id="project.home.quickstart">快速开始</Translate>
                            </Link>
                            <Link className="button button--outline button--primary" to="/docs/guides/overview">
                                <Translate id="project.home.overview">认识 Neta</Translate>
                            </Link>
                        </div>
                    </div>
                    <img className={styles.heroMascot} src={mascot} alt="Neta" width="80" height="80" />
                </div>
            </header>
            <section className={`container ${styles.topics}`} aria-labelledby="neta-topics">
                <h2 id="neta-topics"><Translate id="neta.topics.title">网络编程模型</Translate></h2>
                <div className={styles.grid}>
                    {sections.map(({title: label, description: summary, path}) => <article className={styles.card} key={path}>
                        <h3>{label}</h3>
                        <p>{summary}</p>
                        <Link to={path}><Translate id="project.home.details">了解更多</Translate></Link>
                    </article>)}
                </div>
            </section>
            <section className={styles.participation} aria-labelledby="participation-title">
                <div className="container">
                    <Community>
                        <div className={styles.participationHeading}>
                            <h2 id="participation-title"><Translate id="project.community.title">加入社区</Translate></h2>
                            <a className={styles.licenseBadge} href="https://www.apache.org/licenses/LICENSE-2.0.html"
                               target="_blank" rel="noopener noreferrer" aria-label="Apache License 2.0">
                                <LicenseBadge aria-hidden="true" focusable="false" />
                            </a>
                        </div>
                        <p><Translate id="project.community.description">交流使用经验、反馈问题，参与 Neta 的改进。</Translate></p>
                    </Community>
                </div>
            </section>
        </main>
    </Layout>;
}
