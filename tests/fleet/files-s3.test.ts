/**
 * Files, from a page's client, against tests/fleet/sdk.rs keeping them in a
 * bucket (`PAYDIRT_SDK_S3`): the client asks the server and sends it the bytes,
 * since the uploads flob.rs signs are of no tenant (paydirt#204), the row's
 * write takes the file from the tenant's namespace, and a download is sent to
 * the bucket by a URL it signed -- `307`, or told with `Accept: application/json`.
 *
 * Copied beside payday's `files.test.ts` and `testsrv.ts` by
 * scripts/test-asset-client.sh, which runs it only with a bucket.
 */

import { createGrpcTransport } from '@connectrpc/connect-node'
import { createClient, type Client } from '@connectrpc/connect'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'

import { AssetClient, type Fetch } from '@lesomnus/payday/asset'
import type { Asset } from '@lesomnus/payday/pdpb'

import { RobotService } from '../gen/app/robot_svc_pb.js'
import { TenantService } from '../gen/app/payday/tenant_svc_pb.js'
import { start, type Server } from './testsrv.js'

let srv: Server
let robots: Client<typeof RobotService>
let tenant: Uint8Array

const admin = { authorization: 'Plain @acme/admin' }

/** The bucket's origin, which a URL the store signed is on. */
const bucket = (() => {
	const raw = process.env.PAYDIRT_SDK_S3 ?? ''
	const m = /^(\w+):\/\/[^@]*@([^/]+)\//.exec(raw)
	if (m === null) throw new Error('PAYDIRT_SDK_S3 names no bucket')
	return `${m[1]}://${m[2]}`
})()

beforeAll(async () => {
	srv = await start()
	const transport = createGrpcTransport({
		baseUrl: `http://${srv.addr}`,
		interceptors: [
			(next) => (req) => {
				req.header.set('authorization', admin.authorization)
				return next(req)
			},
		],
	})
	robots = createClient(RobotService, transport)
	tenant = (await createClient(TenantService, transport).get({ ref: { key: { case: 'alias', value: 'acme' } } })).id
}, 90_000)

afterAll(() => {
	srv?.stop()
})

let n = 0

async function written(manual: Asset): Promise<Asset> {
	const made = await robots.add({ tenant: { key: { case: 'id', value: tenant } }, alias: `s3-${n++}`, manual })
	const got = await robots.get({ ref: { key: { case: 'id', value: made.id } } })
	expect(got.manual).toBeDefined()
	return got.manual as Asset
}

/** A client whose requests to the store are kept, method and URL. */
function client(): { c: AssetClient; direct: { method: string; url: string; headers: Record<string, string> }[] } {
	const direct: { method: string; url: string; headers: Record<string, string> }[] = []
	const directFetch: Fetch = (input, init) => {
		direct.push({ method: init?.method ?? 'GET', url: input, headers: { ...(init?.headers ?? {}) } })
		return fetch(input, init)
	}
	return { c: new AssetClient({ baseUrl: `http://${srv.http}`, path: '/files/', headers: admin, directFetch }), direct }
}

describe('a file kept in a bucket', () => {
	it('goes up through the server, is written on a row, and comes down from the bucket', async () => {
		const { c, direct } = client()
		const content = new TextEncoder().encode('to the bucket, from a page')

		const up = await c.upload(new File([content], 'manual.txt', { type: 'text/plain' }))
		expect(up.body.case).toBe('ref')
		expect(direct).toEqual([])

		const row = await written(up)
		expect(row.body.case === 'ref' && row.body.value.size).toBe(BigInt(content.length))

		const got: Blob = await c.download(row)
		expect(new Uint8Array(await got.arrayBuffer())).toEqual(content)
		expect(got.type).toBe('text/plain')
		// One GET, from the bucket, with nothing of the caller's.
		expect(direct.map((d) => d.method)).toEqual(['GET'])
		expect(direct[0]?.url.startsWith(`${bucket}/`)).toBe(true)
		expect(Object.keys(direct[0]?.headers ?? {}).map((k) => k.toLowerCase())).not.toContain('authorization')
	})

	it('is sent to the bucket by 307, or told where it is with Accept: application/json', async () => {
		const { c } = client()
		const content = new TextEncoder().encode('from the bucket, by its signed URL')
		const row = await written(await c.upload(new File([content], 'where.txt')))
		const at = `http://${srv.http}${row.body.case === 'ref' ? row.body.value.url : ''}`

		const res = await fetch(at, { headers: admin, redirect: 'manual' })
		expect(res.status).toBe(307)
		expect(res.headers.get('cache-control')).toBe('no-store')
		const location = res.headers.get('location') ?? ''
		expect(location.startsWith(`${bucket}/`)).toBe(true)
		expect(new Uint8Array(await (await fetch(location)).arrayBuffer())).toEqual(content)

		const told = await fetch(at, { headers: { ...admin, accept: 'application/json' } })
		expect(told.status).toBe(200)
		const where = (await told.json()) as { url: string; expires: string }
		expect(where.url.startsWith(`${bucket}/`)).toBe(true)
		expect(typeof where.expires).toBe('string')
		expect(new Uint8Array(await (await fetch(where.url)).arrayBuffer())).toEqual(content)
	})

	it('already in the bucket is not sent again', async () => {
		let sent = 0
		const counted: Fetch = (input, init) => {
			if (new Headers(init?.headers).get('content-type') === 'application/octet-stream') sent++
			return fetch(input, init)
		}
		const c = new AssetClient({ baseUrl: `http://${srv.http}`, path: '/files/', headers: admin, fetch: counted })
		const content = new TextEncoder().encode('sent once')
		await written(await c.upload(new File([content], 'once.txt')))
		await written(await c.upload(new File([content], 'twice.txt')))
		expect(sent).toBe(1)
	})
})
