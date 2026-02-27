<?php
declare(strict_types=1);
namespace Wwwision\ImportService\DataTarget\ContentRepository;

use Neos\ContentRepository\Core\DimensionSpace\OriginDimensionSpacePoint;
use Neos\ContentRepository\Core\Feature\NodeCreation\Command\CreateNodeAggregateWithNode;
use Neos\ContentRepository\Core\Feature\NodeModification\Command\SetNodeProperties;
use Neos\ContentRepository\Core\Feature\NodeModification\Dto\PropertyValuesToWrite;
use Neos\ContentRepository\Core\Feature\NodeRemoval\Command\RemoveNodeAggregate;
use Neos\ContentRepository\Core\Feature\NodeVariation\Command\CreateNodeVariant;
use Neos\ContentRepository\Core\Feature\SubtreeTagging\Command\TagSubtree;
use Neos\ContentRepository\Core\Feature\SubtreeTagging\Command\UntagSubtree;
use Neos\ContentRepository\Core\Feature\SubtreeTagging\Dto\SubtreeTag;
use Neos\ContentRepository\Core\NodeType\NodeTypeManager;
use Neos\ContentRepository\Core\NodeType\NodeTypeName;
use Neos\ContentRepository\Core\Projection\ContentGraph\AbsoluteNodePath;
use Neos\ContentRepository\Core\Projection\ContentGraph\Filter\FindAncestorNodesFilter;
use Neos\ContentRepository\Core\Projection\ContentGraph\Node;
use Neos\ContentRepository\Core\SharedModel\ContentRepository\ContentRepositoryId;
use Neos\ContentRepository\Core\SharedModel\Node\NodeAggregateId;
use Neos\ContentRepository\Core\SharedModel\Node\NodeVariantSelectionStrategy;
use Neos\ContentRepository\Core\SharedModel\Workspace\WorkspaceName;
use Neos\ContentRepositoryRegistry\ContentRepositoryRegistry;
use Neos\Error\Messages\Error;
use Neos\Error\Messages\Notice;
use Neos\Error\Messages\Result;
use Neos\Error\Messages\Warning;
use Neos\Flow\Annotations as Flow;
use Neos\Fusion\Core\Cache\ContentCache;
use Wwwision\ImportService\DataTarget\DataTargetInterface;
use Wwwision\ImportService\Mapper;
use Wwwision\ImportService\ValueObject\ChangeSet;
use Wwwision\ImportService\ValueObject\DataId;
use Wwwision\ImportService\ValueObject\DataIds;
use Wwwision\ImportService\ValueObject\DataRecordInterface;
use Wwwision\ImportService\ValueObject\DataRecords;
use Wwwision\ImportService\ValueObject\DataVersion;

/**
 * Neos Content Repository Data Target that allows importing records as nodes into the ES Content Repository.
 *
 * Migration notes from Neos <= 8:
 * - "rootNodePath" must now use the Neos 9 absolute-path format: /<Neos.Neos:Sites>/site-name/...
 *   (old format was /sites/site-name/...)
 * - "parentNodeResolver" closures must now return a Neos 9 Node object instead of NodeInterface.
 * - "nodeVariantsResolver" closures must still return arrays of dimension value arrays.
 * - Imported node types must declare a DateTime property named "_importTimestamp" for version-based
 *   change detection; without it every record is treated as updated on each run.
 * - The mapper context no longer contains a "nodeData" key; custom mappers relying on it must be updated.
 */
#[Flow\Proxy(false)]
final class ContentRepositoryTarget implements DataTargetInterface
{
    /**
     * Node property used to persist the import timestamp for version comparison.
     * Must be declared (type: DateTime) in the target NodeType's YAML configuration.
     */
    private const IMPORT_TIMESTAMP_PROPERTY = '_importTimestamp';

    public function __construct(
        private readonly Mapper $mapper,
        private readonly NodeTypeManager $nodeTypeManager,
        private readonly ContentCache $contentCache,
        private readonly ContentRepositoryRegistry $contentRepositoryRegistry,
        private readonly string $nodeTypeName,
        private readonly string|null $rootNodePath,
        private readonly \Closure|null $parentNodeResolver,
        private readonly string|null $rootNodeTypeName,
        private readonly string|null $idPrefix,
        private readonly bool $softDelete,
        private readonly \Closure|null $nodeVariantsResolver,
    ) {
        if ($rootNodePath === null && $parentNodeResolver === null) {
            throw new \InvalidArgumentException('Missing option "rootNodePath" and/or "parentNodeDataResolver"', 1558016570);
        }
    }

    public function computeDataChanges(DataRecords $records, bool $forceUpdates, bool $skipAddedRecords, bool $skipRemovedRecords): ChangeSet
    {
        $cr = $this->contentRepository();
        $contentGraph = $cr->getContentGraph(WorkspaceName::forLive());
        $disabledTag = SubtreeTag::disabled();

        $allIds = [];
        $activeIds = [];
        $localDataLastModificationDates = [];

        foreach ($this->affectedNodeTypeNames() as $nodeTypeName) {
            foreach ($contentGraph->findNodeAggregatesByType(NodeTypeName::fromString($nodeTypeName)) as $aggregate) {
                $aggregateId = $aggregate->nodeAggregateId->value;
                $recordIdentifier = $this->idPrefix !== null
                    ? substr($aggregateId, strlen($this->idPrefix))
                    : $aggregateId;

                $allIds[] = $recordIdentifier;

                $isDisabled = !$aggregate->getCoveredDimensionsTaggedBy($disabledTag, false)->isEmpty();
                if (!$isDisabled) {
                    $activeIds[] = $recordIdentifier;
                }

                $firstDsp = array_values($aggregate->coveredDimensionSpacePoints->points)[0] ?? null;
                if ($firstDsp !== null) {
                    $subgraph = $cr->getContentSubgraph(WorkspaceName::forLive(), $firstDsp);
                    $node = $subgraph->findNodeById($aggregate->nodeAggregateId);
                    if ($node !== null) {
                        $timestamp = $node->getProperty(self::IMPORT_TIMESTAMP_PROPERTY);
                        if ($timestamp instanceof \DateTimeInterface) {
                            $localDataLastModificationDates[$aggregateId] = $timestamp;
                        }
                    }
                }
            }
        }

        $allDataIds = DataIds::fromStringArray($allIds);
        $activeDataIds = DataIds::fromStringArray($activeIds);
        $removedDataIds = $skipRemovedRecords ? DataIds::createEmpty() : $activeDataIds->diff($records->getIds());

        $isUpdatedClosure = function (DataRecordInterface $record) use ($localDataLastModificationDates) {
            if ($record->version()->isNotSet()) {
                return true;
            }
            if (!\array_key_exists($record->id()->value, $localDataLastModificationDates)) {
                return true;
            }
            $localVersion = DataVersion::fromDateTime($localDataLastModificationDates[$record->id()->value]);
            return $record->version()->isHigherThan($localVersion);
        };

        $updatedRecords = DataRecords::createEmpty();
        $addedRecords = DataRecords::createEmpty();
        foreach ($records as $record) {
            if (!$allDataIds->has($record->id())) {
                if (!$skipAddedRecords) {
                    $addedRecords = $addedRecords->withRecord($record);
                }
                continue;
            }
            if ($forceUpdates || $isUpdatedClosure($record)) {
                $updatedRecords = $updatedRecords->withRecord($record);
            }
        }
        return ChangeSet::fromAddedUpdatedAndRemoved($addedRecords, $updatedRecords, $removedDataIds);
    }

    public function addRecord(DataRecordInterface $record): void
    {
        $cr = $this->contentRepository();
        $nodeAggregateId = NodeAggregateId::fromString($this->nodeIdentifier($record->id()));

        if ($this->parentNodeResolver !== null) {
            $parentNode = \call_user_func($this->parentNodeResolver, $record);
            if (!$parentNode instanceof Node) {
                throw new \RuntimeException(sprintf('The "parentNodeResolver" must return an instance of %s, got: %s for record "%s"', Node::class, get_debug_type($parentNode), $record->id()->value), 1563977620);
            }
        } else {
            $parentNode = $this->getNodeByAbsolutePath($this->rootNodePath);
        }

        $parentAggregateId = $parentNode->aggregateId;

        if ($this->nodeVariantsResolver !== null) {
            $nodeVariants = \call_user_func($this->nodeVariantsResolver, $record);
            if (!\is_array($nodeVariants)) {
                throw new \RuntimeException(sprintf('The "nodeVariantsResolver" must return an array, got: %s for record "%s"', get_debug_type($nodeVariants), $record->id()->value), 1563977893);
            }
            if ($nodeVariants === []) {
                throw new \RuntimeException(sprintf('The "nodeVariantsResolver" returned an empty array for record "%s"', $record->id()->value), 1563977956);
            }
        } else {
            $nodeVariants = [$parentNode->originDimensionSpacePoint->coordinates];
        }

        $properties = $this->buildPropertyValues($record);
        $firstOriginDsp = null;
        foreach ($nodeVariants as $dimensionValues) {
            $originDsp = OriginDimensionSpacePoint::fromLegacyDimensionArray(
                array_map(static fn($v) => is_array($v) ? $v : [$v], $dimensionValues)
            );
            if ($firstOriginDsp === null) {
                $cr->handle(CreateNodeAggregateWithNode::create(
                    WorkspaceName::forLive(),
                    $nodeAggregateId,
                    NodeTypeName::fromString($this->nodeTypeName),
                    $originDsp,
                    $parentAggregateId,
                    initialPropertyValues: $properties,
                ));
                $firstOriginDsp = $originDsp;
            } else {
                $cr->handle(CreateNodeVariant::create(
                    WorkspaceName::forLive(),
                    $nodeAggregateId,
                    $firstOriginDsp,
                    $originDsp,
                ));
                $cr->handle(SetNodeProperties::create(
                    WorkspaceName::forLive(),
                    $nodeAggregateId,
                    $originDsp,
                    $properties,
                ));
            }
        }
    }

    public function updateRecord(DataRecordInterface $record): void
    {
        $cr = $this->contentRepository();
        $nodeAggregateId = NodeAggregateId::fromString($this->nodeIdentifier($record->id()));
        $contentGraph = $cr->getContentGraph(WorkspaceName::forLive());
        $aggregate = $contentGraph->findNodeAggregateById($nodeAggregateId);
        if ($aggregate === null) {
            throw new \RuntimeException(sprintf('Could not find node aggregate "%s".', $nodeAggregateId->value), 1529323300);
        }

        $properties = $this->buildPropertyValues($record);
        foreach ($aggregate->occupiedDimensionSpacePoints->getPoints() as $originDsp) {
            $cr->handle(SetNodeProperties::create(
                WorkspaceName::forLive(),
                $nodeAggregateId,
                $originDsp,
                $properties,
            ));
        }

        // Re-enable if previously disabled
        $disabledTag = SubtreeTag::disabled();
        $disabledDimensions = $aggregate->getCoveredDimensionsTaggedBy($disabledTag, false);
        if (!$disabledDimensions->isEmpty()) {
            $firstDisabledDsp = array_values($disabledDimensions->points)[0];
            $cr->handle(UntagSubtree::create(
                WorkspaceName::forLive(),
                $nodeAggregateId,
                $firstDisabledDsp,
                NodeVariantSelectionStrategy::STRATEGY_ALL_VARIANTS,
                $disabledTag,
            ));
        }
    }

    public function removeRecord(DataId $dataId): void
    {
        $cr = $this->contentRepository();
        $nodeAggregateId = NodeAggregateId::fromString($this->nodeIdentifier($dataId));
        $contentGraph = $cr->getContentGraph(WorkspaceName::forLive());
        $aggregate = $contentGraph->findNodeAggregateById($nodeAggregateId);
        if ($aggregate === null) {
            return;
        }

        $firstDsp = array_values($aggregate->coveredDimensionSpacePoints->points)[0] ?? null;
        if ($firstDsp === null) {
            return;
        }

        if ($this->softDelete) {
            $cr->handle(TagSubtree::create(
                WorkspaceName::forLive(),
                $nodeAggregateId,
                $firstDsp,
                NodeVariantSelectionStrategy::STRATEGY_ALL_VARIANTS,
                SubtreeTag::disabled(),
            ));
        } else {
            $cr->handle(RemoveNodeAggregate::create(
                WorkspaceName::forLive(),
                $nodeAggregateId,
                $firstDsp,
                NodeVariantSelectionStrategy::STRATEGY_ALL_VARIANTS,
            ));
        }
    }

    public function removeAll(): int
    {
        $cr = $this->contentRepository();
        $contentGraph = $cr->getContentGraph(WorkspaceName::forLive());

        $rootAggregateId = null;
        if ($this->rootNodePath !== null) {
            $rootNode = $this->getNodeByAbsolutePath($this->rootNodePath);
            $rootAggregateId = $rootNode->aggregateId;
        }

        $numberOfRemovedNodes = 0;
        foreach ($this->affectedNodeTypeNames() as $nodeTypeName) {
            foreach ($contentGraph->findNodeAggregatesByType(NodeTypeName::fromString($nodeTypeName)) as $aggregate) {
                $firstDsp = array_values($aggregate->coveredDimensionSpacePoints->points)[0] ?? null;
                if ($firstDsp === null) {
                    continue;
                }

                if ($rootAggregateId !== null) {
                    $subgraph = $cr->getContentSubgraph(WorkspaceName::forLive(), $firstDsp);
                    $ancestors = $subgraph->findAncestorNodes($aggregate->nodeAggregateId, FindAncestorNodesFilter::create());
                    $isUnderRoot = false;
                    foreach ($ancestors as $ancestor) {
                        if ($ancestor->aggregateId->equals($rootAggregateId)) {
                            $isUnderRoot = true;
                            break;
                        }
                    }
                    if (!$isUnderRoot) {
                        continue;
                    }
                }

                if ($this->softDelete) {
                    $cr->handle(TagSubtree::create(
                        WorkspaceName::forLive(),
                        $aggregate->nodeAggregateId,
                        $firstDsp,
                        NodeVariantSelectionStrategy::STRATEGY_ALL_VARIANTS,
                        SubtreeTag::disabled(),
                    ));
                } else {
                    $cr->handle(RemoveNodeAggregate::create(
                        WorkspaceName::forLive(),
                        $aggregate->nodeAggregateId,
                        $firstDsp,
                        NodeVariantSelectionStrategy::STRATEGY_ALL_VARIANTS,
                    ));
                }
                $numberOfRemovedNodes++;
            }
        }

        $this->finalize();
        return $numberOfRemovedNodes;
    }

    public function finalize(): void
    {
        $this->contentCache->flushByTag(ContentCache::TAG_EVERYTHING);
    }

    public function setup(): Result
    {
        $result = new Result();
        if ($this->parentNodeResolver !== null) {
            return $result;
        }
        if ($this->rootNodePath !== null) {
            try {
                $rootNode = $this->getNodeByAbsolutePath($this->rootNodePath);
                $result->addNotice(new Notice('Root node of type "%s" exists at "%s"', null, [$rootNode->nodeTypeName->value, $this->rootNodePath]));
            } catch (\RuntimeException $exception) {
                if ($this->rootNodeTypeName === null) {
                    $result->addError(new Error('%s. No "rootNodeType" is configured', $exception->getCode(), [$exception->getMessage()]));
                } else {
                    $result->addWarning(new Warning('%s. Trying to create root node of type "%s"', $exception->getCode(), [$exception->getMessage(), $this->rootNodeTypeName]));
                    $result->addError(new Error(
                        'Automatic root node creation is not supported in Neos 9. Please create the node at "%s" of type "%s" manually via the Neos backend.',
                        0,
                        [$this->rootNodePath, $this->rootNodeTypeName]
                    ));
                }
            }
        } else {
            $result->addWarning(new Warning('No "rootNodePath" or "parentNodeResolver" configured'));
        }
        return $result;
    }

    /**
     * @return string[]
     */
    private function affectedNodeTypeNames(): array
    {
        $nodeTypeNames = [$this->nodeTypeName];
        foreach ($this->nodeTypeManager->getSubNodeTypes($this->nodeTypeName) as $nodeType) {
            $nodeTypeNames[] = $nodeType->getName();
        }
        return $nodeTypeNames;
    }

    private function buildPropertyValues(DataRecordInterface $record): PropertyValuesToWrite
    {
        $properties = PropertyValuesToWrite::fromArray(
            $this->mapper->mapRecord($record, [])
        );
        if ($record->hasAttribute('_timestamp')) {
            $properties = $properties->withValue(self::IMPORT_TIMESTAMP_PROPERTY, $record->attribute('_timestamp'));
        }
        return $properties;
    }

    private function getNodeByAbsolutePath(string $path): Node
    {
        $cr = $this->contentRepository();
        $contentGraph = $cr->getContentGraph(WorkspaceName::forLive());
        $sitesAggregate = $contentGraph->findRootNodeAggregateByType(NodeTypeName::fromString('Neos.Neos:Sites'));
        $firstDsp = array_values($sitesAggregate->coveredDimensionSpacePoints->points)[0] ?? null;
        if ($firstDsp === null) {
            throw new \RuntimeException('Could not find any dimension space point for the Sites root aggregate.', 1558447153);
        }
        $subgraph = $cr->getContentSubgraph(WorkspaceName::forLive(), $firstDsp);
        $node = $subgraph->findNodeByAbsolutePath(AbsoluteNodePath::fromString($path));
        if ($node === null) {
            throw new \RuntimeException(sprintf('Could not find node at path "%s". Note: Neos 9 paths use the format /<NodeType>/path/segments', $path), 1558447168);
        }
        return $node;
    }

    private function nodeIdentifier(DataId $dataId): string
    {
        return $this->idPrefix !== null ? $this->idPrefix . $dataId->value : $dataId->value;
    }

    private function contentRepository(): \Neos\ContentRepository\Core\ContentRepository
    {
        return $this->contentRepositoryRegistry->get(ContentRepositoryId::fromString('default'));
    }
}
