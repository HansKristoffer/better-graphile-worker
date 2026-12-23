import {
	defineContract,
	postgres16,
	postgresDriver
} from '@prisma/orm-postgres/contract-builder'
import postgres from '@prisma/orm-postgres/runtime'
import type { Pool } from 'pg'

export const ORDER_TABLE = `bgw_prisma8_order_${process.pid}`

const contract = defineContract(
	{ requiredCapabilities: [...postgres16, ...postgresDriver] },
	({ field, model, type }) => ({
		models: {
			Order: model('Order', {
				fields: { id: field.column(type.String()).id() }
			}).sql({ table: ORDER_TABLE })
		}
	})
)

/** The real Prisma 8 client, with one model stored in `ORDER_TABLE`. */
export const createPrisma8 = (pool: Pool) => postgres({ contract, pg: pool })
