<?php

namespace Flowpack\ElasticSearch\ContentRepositoryQueueIndexer\Aop;

use Neos\ContentRepository\Domain\Model\Node;
use Neos\Flow\Annotations as Flow;
use Neos\Flow\Aop\JoinPointInterface;
use Neos\Neos\Fusion\Cache\ContentCacheFlusher;

/**
 * @Flow\Aspect
 */
class FlushContentCacheAfterIndexingAspect
{
    /**
     * @Flow\Inject
     * @var ContentCacheFlusher
     */
    protected $contentCacheFlusher;

    /**
     * @param  JoinPointInterface  $joinPoint
     * @return void
     *
     * @Flow\AfterReturning("method(Flowpack\ElasticSearch\ContentRepositoryAdaptor\Driver\Version6\IndexerDriver->document())")
     */
    public function afterDocumentIndexing(JoinPointInterface $joinPoint): void
    {
        $node = $joinPoint->getMethodArgument('node');
        if (!$node instanceof Node) {
            return;
        }
        $this->contentCacheFlusher->registerNodeChange($node);
    }
}
